#!/usr/bin/env python3
"""Export FOMC-RoBERTa (gtfintechlab/FOMC-RoBERTa: hawkish / dovish / neutral sentences of FOMC texts; Shah, Paturi and Chava,
ACL 2023; CC BY-NC 4.0) to int8 ONNX for fedtone.py. Runs once in the data workflow when the model cache is empty, so the
10-minute loop only needs onnxruntime and tokenizers.   python .github/scripts/fomc_model.py ~/.cache/sandy-fomc
"""
import json, os, sys

import torch
from transformers import AutoModelForSequenceClassification, AutoTokenizer
from onnxruntime.quantization import QuantType, quantize_dynamic

M = "gtfintechlab/FOMC-RoBERTa"
d = sys.argv[1] if len(sys.argv) > 1 else os.path.expanduser("~/.cache/sandy-fomc")
os.makedirs(d, exist_ok=True)
tok = AutoTokenizer.from_pretrained(M)
model = AutoModelForSequenceClassification.from_pretrained(M).eval()
enc = tok(["The Committee decided to raise the target range for the federal funds rate."], return_tensors="pt")
fp32 = os.path.join(d, "model.onnx")
with torch.no_grad():
    torch.onnx.export(model, (enc["input_ids"], enc["attention_mask"]), fp32, input_names=["input_ids", "attention_mask"],
                      output_names=["logits"], opset_version=17, dynamo=False,
                      dynamic_axes={"input_ids": {0: "b", 1: "t"}, "attention_mask": {0: "b", 1: "t"}, "logits": {0: "b"}})
quantize_dynamic(fp32, os.path.join(d, "model_quantized.onnx"), weight_type=QuantType.QInt8)
os.remove(fp32)
for f in os.listdir(d):
    if f.endswith(".data") or f.endswith(".onnx.data"): os.remove(os.path.join(d, f))
tok.backend_tokenizer.save(os.path.join(d, "tokenizer.json"))
json.dump({"id2label": {str(k): v for k, v in model.config.id2label.items()}, "source": M}, open(os.path.join(d, "config.json"), "w"))

# Self-check on three sentences whose answer is not in doubt
import numpy as np, onnxruntime as ort
from tokenizers import Tokenizer
s = ort.InferenceSession(os.path.join(d, "model_quantized.onnx"), providers=["CPUExecutionProvider"])
t = Tokenizer.from_file(os.path.join(d, "tokenizer.json")); t.enable_padding(pad_id=1, pad_token="<pad>")
X = ["The Committee decided to raise the target range for the federal funds rate to 5-1/4 to 5-1/2 percent.",
     "The Committee decided to lower the target range for the federal funds rate by 1/2 percentage point.",
     "The meeting was held in the offices of the Board of Governors."]
e = t.encode_batch(X)
lg = s.run(None, {"input_ids": np.array([x.ids for x in e]), "attention_mask": np.array([x.attention_mask for x in e])})[0]
print("labels", model.config.id2label, "argmax", lg.argmax(1).tolist(), "size MB", round(os.path.getsize(os.path.join(d, "model_quantized.onnx")) / 1e6))
