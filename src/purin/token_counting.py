"""Shared offline tokenization for context budgets and perception."""

import gzip
from functools import cache
from importlib.resources import files

from tokenizers import Tokenizer


@cache
def _tokenizer() -> Tokenizer:
    asset = files("purin").joinpath("events", "core", "deepseek_v4_tokenizer.json.gz")
    return Tokenizer.from_buffer(gzip.decompress(asset.read_bytes()))


def count_tokens(text: str) -> int:
    return len(_tokenizer().encode(text, add_special_tokens=False)) if text else 0
