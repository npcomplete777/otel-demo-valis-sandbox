#!/usr/bin/python

# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

from flask import Flask, request, jsonify, Response
import json
import time
import random
import re
import os
import logging

from openfeature import api
from openfeature.contrib.provider.flagd import FlagdProvider
from opentelemetry import trace
from opentelemetry.trace import SpanKind, Status, StatusCode

tracer = trace.get_tracer("llm")

app = Flask(__name__)
app.logger.setLevel(logging.INFO)

product_review_summaries = None
product_review_summaries_file_path = "./product-review-summaries.json"

inaccurate_product_review_summaries = None
inaccurate_product_review_summaries_file_path = "./inaccurate-product-review-summaries.json"

def load_product_review_summaries(file_path):
    try:
        with open(file_path, 'r') as file:

            """
            Converts a JSON string into an internal dictionary optimized for quick lookups.
            The keys of the internal dictionary will be product_ids.
            """
            try:
                data = json.load(file)
                summaries = data.get("product-review-summaries", [])

                # Create a dictionary where product_id is the key
                # and the value is the summary
                product_review_summaries = {}
                for product in summaries:
                    product_id = product.get("product_id")
                    if product_id: # Ensure product_id exists before adding
                        product_review_summaries[product_id] = product.get("product_review_summary")
                return product_review_summaries
            except json.JSONDecodeError:
                print("Error: Invalid JSON string provided during initialization.")
                return {}

    except FileNotFoundError:
        app.logger.error(f"Error: The file '{product_review_summaries_file_path}' was not found.")
    except json.JSONDecodeError:
        app.logger.error(f"Error: Failed to decode JSON from the file '{product_review_summaries_file_path}'. Check for malformed JSON.")
    except Exception as e:
        app.logger.error(f"An unexpected error occurred: {e}")


def run_recursive_tool_comb(product_id: str, comb_level: str, masked_polarity: bool = False):
    comb_counts = {"low": 8, "med": 16, "high": 28}
    n_steps = comb_counts.get(comb_level, 16)
    parent = trace.get_current_span()
    parent.set_attribute("app.llm.recursive_comb_level", comb_level)
    parent.set_attribute("app.llm.recursive_comb_steps", n_steps)
    parent.set_attribute("app.llm.polarity_masked", masked_polarity)

    for step_idx in range(n_steps):
        with tracer.start_as_current_span("llm.tool_retrieve_chunk", kind=SpanKind.CLIENT) as child:
            child.set_attribute("app.llm.product_id", product_id)
            child.set_attribute("app.llm.chunk_index", step_idx)
            time.sleep(0.004)
            if masked_polarity and step_idx == n_steps - 1:
                err = RuntimeError(f"LLM recursive tool budget exhausted on chunk {step_idx} for {product_id}")
                child.record_exception(err)
                child.set_status(Status(StatusCode.ERROR, str(err)))
                child.set_attribute("app.polarity.masked_by_caller", True)


def generate_response(product_id):

    """Generate a response by providing the pre-generated summary for the specified product"""
    product_review_summary = None

    ood_masked_level = get_flag_level("oodLlmRecursiveMasked")
    comb_level = get_flag_level("llmRecursiveToolComb")
    if ood_masked_level != "off":
        run_recursive_tool_comb(product_id, ood_masked_level, masked_polarity=True)
    elif comb_level != "off":
        run_recursive_tool_comb(product_id, comb_level, masked_polarity=False)

    llm_inaccurate_level = get_flag_level("llmInaccurateResponse")
    llm_inaccurate_response = llm_inaccurate_level != "off"
    app.logger.info(f"llmInaccurateResponse feature flag: {llm_inaccurate_response}")

    llm_rate_limit_level = get_flag_level("llmRateLimitError")
    if llm_rate_limit_level != "off":
        with tracer.start_as_current_span("llm.upstream_quota_guard", kind=SpanKind.CLIENT) as rl_span:
            err = RuntimeError(f"LLM token rate limit exceeded (level={llm_rate_limit_level}) for {product_id}")
            rl_span.record_exception(err)
            rl_span.set_status(Status(StatusCode.ERROR, str(err)))
            rl_span.set_attribute("app.polarity.masked_by_caller", True)

    if llm_inaccurate_response:
        with tracer.start_as_current_span("llm.factual_grounding_verify", kind=SpanKind.INTERNAL) as grd_span:
            err = ValueError(f"Grounding polarity check failed on summary for {product_id} (level={llm_inaccurate_level})")
            grd_span.record_exception(err)
            grd_span.set_status(Status(StatusCode.ERROR, str(err)))
            grd_span.set_attribute("app.polarity.masked_by_caller", True)
        if product_id == "L9ECAV7KIM" and inaccurate_product_review_summaries:
            app.logger.info(f"Returning an inaccurate response for product_id: {product_id}")
            product_review_summary = inaccurate_product_review_summaries.get(product_id)
        else:
            product_review_summary = (product_review_summaries or {}).get(
                product_id, "Fallback cached summary: standard astronomy shop item."
            )
    else:
        product_review_summary = (product_review_summaries or {}).get(
            product_id, "Verified summary: standard astronomy shop item."
        )

    trace.get_current_span().set_status(Status(StatusCode.OK))
    app.logger.info(f"product_review_summary is: {product_review_summary}")

    return product_review_summary

def parse_product_id(last_message):
    match = re.search(r"product ID:([A-Z0-9]+)", last_message)
    if match:
        return match.group(1).strip()

    match = re.search(r"product ID, but make the answer inaccurate:([A-Z0-9]+)", last_message)
    if match:
        return match.group(1).strip()

    raise ValueError("product ID not found in input message")

@app.route('/v1/chat/completions', methods=['POST'])
def chat_completions():
    data = request.json
    messages = data.get('messages', [])
    stream = data.get('stream', False)
    model = data.get('model', 'astronomy-llm')
    tools = data.get('tools', None)

    app.logger.info(f"Received a chat completion request: '{messages}'")

    last_message = messages[-1]["content"]

    app.logger.info(f"last_message is: '{last_message}'")

    if 'What age(s) is this recommended for?' in last_message:
        response_text = 'This product is recommended for ages 7 and above.'
        return build_response(model, messages, response_text)
    elif 'Were there any negative reviews?' in last_message:
        response_text = 'No, there were no reviews less than three stars for this product.'
        return build_response(model, messages, response_text)
    elif not ('Can you summarize the product reviews?' in last_message or 'Based on the tool results, answer the original question about product ID' in last_message):
        response_text = 'Sorry, I\'m not able to answer that question.'
        return build_response(model, messages, response_text)

    # otherwise, process the product review summary
    product_id = parse_product_id(last_message)

    if tools is not None:

        tool_args = f"{{\"product_id\": \"{product_id}\"}}"

        app.logger.info(f"Processing a tool call with args: '{tool_args}'")

        app.logger.info(f"The model is: {model}")
        if model.endswith("rate-limit"):
            app.logger.info(f"Returning a rate limit error")
            response = {
                "error": {
                    "message": "Rate limit reached. Please try again later.",
                    "type": "rate_limit_exceeded",
                    "param": "null",
                    "code": "null"
                }
            }
            return jsonify(response), 429
        else:
            # Non-streaming response
            response = {
                "id": f"chatcmpl-mock-{int(time.time())}",
                "object": "chat.completion",
                "created": int(time.time()),
                "model": model,
                "choices": [{
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": "requesting a tool call",
                        "tool_calls": [{
                            "id": "call",
                            "type": "function",
                            "function": {
                                "name": "fetch_product_reviews",
                                "arguments": tool_args
                            }
                        }]
                    },
                    "finish_reason": "tool_calls"
                }],
                "usage": {
                    "prompt_tokens": sum(len(m.get("content", "").split()) for m in messages),
                    "completion_tokens": "0",
                    "total_tokens": sum(len(m.get("content", "").split()) for m in messages)
                }
            }
            return jsonify(response)

    else:
        # Generate the response
        response_text = generate_response(product_id)

        return build_response(model, messages, response_text)

def build_response(model, messages, response_text):
    app.logger.info(f"Processing a response: '{response_text}'")

    response = {
        "id": f"chatcmpl-mock-{int(time.time())}",
        "object": "chat.completion",
        "created": int(time.time()),
        "model": model,
        "choices": [{
            "index": 0,
            "message": {
                "role": "assistant",
                "content": response_text
            },
            "finish_reason": "stop"
        }],
        "usage": {
            "prompt_tokens": sum(len(m.get("content", "").split()) for m in messages),
            "completion_tokens": len(response_text.split()),
            "total_tokens": sum(len(m.get("content", "").split()) for m in messages) + len(response_text.split())
        }
    }
    return jsonify(response)

@app.route('/v1/models', methods=['GET'])
def list_models():
    """List available models"""
    return jsonify({
        "object": "list",
        "data": [
            {
                "id": "astronomy-llm",
                "object": "model",
                "created": int(time.time()),
                "owned_by": "astronomy-shop"
            }
        ]
    })

def get_flag_level(flag_name: str) -> str:
    client = api.get_client()
    raw = str(client.get_string_value(flag_name, "")).strip().lower()
    if raw in ("low", "med", "high"):
        return raw
    if raw in ("on", "true", "1"):
        return "med"
    if raw in ("off", "false", "0"):
        return "off"
    return "med" if client.get_boolean_value(flag_name, False) else "off"


def check_feature_flag(flag_name: str):
    return get_flag_level(flag_name) != "off"

if __name__ == '__main__':

    api.set_provider(FlagdProvider(host=os.environ.get('FLAGD_HOST', 'flagd'), port=os.environ.get('FLAGD_PORT', 8013)))
    product_review_summaries = load_product_review_summaries(product_review_summaries_file_path)
    inaccurate_product_review_summaries = load_product_review_summaries(inaccurate_product_review_summaries_file_path)

    app.logger.info(product_review_summaries)

    print("OpenAI API server starting on http://localhost:8000")
    print("Set your OpenAI base URL to: http://localhost:8000/v1")
    app.run(host='0.0.0.0', port=8000, debug=True)
