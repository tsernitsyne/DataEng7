"""Text-only System One interface for the T-Decision-1 New256 readout."""

import argparse
import json
import math
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.request import Request, urlopen


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://127.0.0.1:18083")
    parser.add_argument("--model", default="t-decision-1-0.8b-q5_k_m")
    parser.add_argument("--port", type=int, default=18084)
    parser.add_argument("--profile", type=Path, required=True)
    parser.add_argument("--reference-readout", action="store_true",
                        help="Read original logits with the publisher's 256/vocabulary fallback")
    args = parser.parse_args()
    profile = json.loads(args.profile.read_text(encoding="utf-8"))
    if profile["contract_id"] != "oss-new256-ascii-v1" or profile["status"] != "verified":
        raise ValueError("Expected the verified T-Decision-1 New256 profile")

    def request(path, data=None):
        body = json.dumps(data, ensure_ascii=False).encode("utf-8") if data is not None else None
        url = args.url.rstrip("/") + path
        with urlopen(Request(url, body, {"Content-Type": "application/json"}), timeout=80) as response:
            return json.load(response)

    [server_model] = request("/v1/models")["data"]
    if server_model["id"] != args.model:
        raise ValueError(f"Unexpected model on llama.cpp: {server_model['id']}")
    vocab_size = server_model["meta"]["n_vocab"]

    def answer(state, question):
        options = question["criteria"]
        if question["type"] != "choice" or not 1 <= len(options) <= len(profile["labels"]):
            raise ValueError("The bridge accepts text choice questions")
        labels = profile["labels"][:len(options)]
        token_ids = profile["token_ids"][:len(options)]
        choices = "\n".join(f"{letter}: {description or key}"
                            for letter, (key, description) in zip(labels, options.items(), strict=True))
        state_json = json.dumps(state, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        prompt = (
            "Decide using the state below. Return only the label of the best option.\n"
            f"State:\n{state_json}\nQuestion:\n{question['instructions']}\nOptions:\n{choices}"
        )
        rendered = request("/apply-template", {
            "messages": [{"role": "user", "content": prompt}],
            "add_generation_prompt": True, "chat_template_kwargs": {"enable_thinking": False},
        })["prompt"]
        tokens = request("/tokenize", {
            "content": rendered, "add_special": False, "parse_special": True,
        })["tokens"]
        for label, token in zip(labels, token_ids, strict=True):
            rendered_label = request("/tokenize", {
                "content": rendered + label, "add_special": False, "parse_special": True,
            })["tokens"]
            if rendered_label != [*tokens, token]:
                raise ValueError(f"Token {label} does not match the New256 profile")
        payload = {
            "prompt": tokens, "n_predict": 1, "temperature": 0.0, "cache_prompt": False,
            "stream": False, "ignore_eos": True, "post_sampling_probs": False,
        }
        if not args.reference_readout:
            # A common offset preserves logit differences between the answer tokens.
            # Check exactly which IDs the sampler retained.
            [sampled] = request("/completion", {
                **payload, "temperature": 1.0, "top_k": len(token_ids), "top_p": 1.0,
                "min_p": 0.0, "repeat_penalty": 1.0, "post_sampling_probs": True,
                "logit_bias": [[token, 100.0] for token in token_ids], "n_probs": len(token_ids),
            })["completion_probabilities"]
            limited = {entry["id"]: entry["prob"] for entry in sampled["top_probs"]}
            if set(limited) == set(token_ids):
                probabilities = {key: limited[token] for key, token in zip(options, token_ids, strict=True)}
                return {"type": "choice", "choice": max(probabilities, key=probabilities.get),
                        "probabilities": probabilities}
        for count in (256, vocab_size):
            [position] = request("/completion", {**payload, "n_probs": count})["completion_probabilities"]
            scores = {row["id"]: row["logprob"] for row in position["top_logprobs"]
                      if row["id"] in token_ids}
            if len(scores) == len(token_ids):
                maximum = max(scores.values())
                masses = [math.exp(scores[token] - maximum) for token in token_ids]
                total = sum(masses)
                probabilities = {key: mass / total for key, mass in zip(options, masses, strict=True)}
                return {"type": "choice", "choice": max(probabilities, key=probabilities.get),
                        "probabilities": probabilities}
        raise ValueError("llama.cpp did not return all choice token scores")

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            if self.path != "/v1/systemone":
                self.send_error(404)
                return
            try:
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                if body.get("model", args.model) != args.model:
                    raise ValueError("Requested model does not match the served model")
                answers = {name: answer(body["state"], question)
                           for name, question in body["questions"].items()}
                payload = json.dumps({"model": args.model, "answers": answers},
                                     ensure_ascii=False).encode("utf-8")
            except (KeyError, TypeError, ValueError, OSError) as exc:
                self.log_error("%s", exc)
                self.send_error(502, "Decision request failed")
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    with ThreadingHTTPServer(("127.0.0.1", args.port), Handler) as server:
        print(f"Serving {args.model} at http://127.0.0.1:{args.port}/v1/systemone", flush=True)
        server.serve_forever()


if __name__ == "__main__":
    main()
