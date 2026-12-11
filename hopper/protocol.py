"""Strict JSON decoding shared by inbound RPC, upstream RPC and discovery."""

import json
import math


def _number(value):
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("non-finite JSON number")
    return number


def _object(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate JSON member")
    return obj


def _check_depth(value, level=0):
    if level > 64:
        raise ValueError("JSON nesting exceeds limit")
    for item in value.values() if isinstance(value, dict) else value:
        if isinstance(item, (dict, list)):
            _check_depth(item, level + 1)


def decode_json(raw):
    try:
        value = json.loads(raw.decode("utf-8"), parse_constant=_number, parse_float=_number,
                           object_pairs_hook=_object)
    except RecursionError:
        raise ValueError("JSON nesting exceeds limit") from None
    if isinstance(value, (dict, list)):
        _check_depth(value)
    return value
