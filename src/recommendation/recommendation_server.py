#!/usr/bin/python

# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0


# Python
import os
import random
from concurrent import futures

# Pip
import grpc
from opentelemetry import trace, metrics
from opentelemetry.trace import SpanKind, Status, StatusCode
from opentelemetry._logs import set_logger_provider
from opentelemetry.exporter.otlp.proto.grpc._log_exporter import (
    OTLPLogExporter,
)
from opentelemetry.sdk._logs import LoggerProvider, LoggingHandler
from opentelemetry.sdk._logs.export import BatchLogRecordProcessor
from opentelemetry.sdk.resources import Resource

from openfeature import api
from openfeature.contrib.provider.flagd import FlagdProvider

from openfeature.contrib.hook.opentelemetry import TracingHook

# Local
import logging
import demo_pb2
import demo_pb2_grpc
from grpc_health.v1 import health_pb2
from grpc_health.v1 import health_pb2_grpc

from metrics import (
    init_metrics
)

cached_ids = []
first_run = True

class RecommendationService(demo_pb2_grpc.RecommendationServiceServicer):
    def ListRecommendations(self, request, context):
        prod_list = get_product_list(request.product_ids)
        span = trace.get_current_span()
        span.set_attribute("app.products_recommended.count", len(prod_list))
        logger.info(f"Receive ListRecommendations for product ids:{prod_list}")

        # build and return response
        response = demo_pb2.ListRecommendationsResponse()
        response.product_ids.extend(prod_list)

        # Collect metrics for this service
        rec_svc_metrics["app_recommendations_counter"].add(len(prod_list), {'recommendation.type': 'catalog'})

        return response

    def Check(self, request, context):
        return health_pb2.HealthCheckResponse(
            status=health_pb2.HealthCheckResponse.SERVING)

    def Watch(self, request, context):
        return health_pb2.HealthCheckResponse(
            status=health_pb2.HealthCheckResponse.UNIMPLEMENTED)


def get_product_list(request_product_ids):
    global first_run
    global cached_ids
    with tracer.start_as_current_span("get_product_list") as span:
        max_responses = 5

        # Formulate the list of characters to list of strings
        request_product_ids_str = ''.join(request_product_ids)
        request_product_ids = request_product_ids_str.split(',')

        # Feature flag scenario - Cache Leak
        if check_feature_flag("recommendationCacheFailure"):
            span.set_attribute("app.recommendation.cache_enabled", True)
            if random.random() < 0.5 or first_run:
                first_run = False
                span.set_attribute("app.cache_hit", False)
                logger.info("get_product_list: cache miss")
                cat_response = product_catalog_stub.ListProducts(demo_pb2.Empty())
                response_ids = [x.id for x in cat_response.products]
                cached_ids = cached_ids + response_ids
                cached_ids = cached_ids + cached_ids[:len(cached_ids) // 4]
                product_ids = cached_ids
            else:
                span.set_attribute("app.cache_hit", True)
                logger.info("get_product_list: cache hit")
                product_ids = cached_ids
        else:
            span.set_attribute("app.recommendation.cache_enabled", False)
            cat_response = product_catalog_stub.ListProducts(demo_pb2.Empty())
            product_ids = [x.id for x in cat_response.products]

        span.set_attribute("app.products.count", len(product_ids))

        # Create a filtered list of products excluding the products received as input
        filtered_products = list(set(product_ids) - set(request_product_ids))
        num_products = len(filtered_products)
        span.set_attribute("app.filtered_products.count", num_products)
        num_return = min(max_responses, num_products)

        # Sample list of indicies to return
        indices = random.sample(range(num_products), num_return)
        # Fetch product ids from indices
        prod_list = [filtered_products[i] for i in indices]

        span.set_attribute("app.filtered_products.list", prod_list)

        # Feature flag scenario - v5.0 Basis e1 Comb (N in {12, 24, 40}) & e7 Polarity Split mask
        comb_level = get_flag_level("recommendationServiceNPlusOne")
        if comb_level == "off":
            comb_level = get_flag_level("compoundCacheStampede")
        polarity_mask = (
            get_flag_level("recommendationPolarityMask") != "off"
            or get_flag_level("productCatalogFailure") != "off"
            or get_flag_level("compoundMetastableRetryStorm") != "off"
        )

        if comb_level != "off" or polarity_mask:
            comb_counts = {"low": 12, "med": 24, "high": 40}
            target_calls = comb_counts.get(comb_level, len(prod_list) if prod_list else 5)
            span.set_attribute("app.recommendation.mode", "n_plus_one" if comb_level != "off" else "polarity_masked")
            span.set_attribute("app.recommendation.comb_level", comb_level)
            span.set_attribute("app.recommendation.comb_target_calls", target_calls)
            span.set_attribute("app.recommendation.polarity_mask", polarity_mask)
            logger.info(
                f"get_product_list: active hook mode (comb_level={comb_level}, calls={target_calls}, polarity_mask={polarity_mask})"
            )

            lookup_cycle = list(product_ids) if product_ids else list(prod_list) or ["OLJCESPC7Z"]
            if polarity_mask and "OLJCESPC7Z" not in lookup_cycle:
                lookup_cycle.insert(0, "OLJCESPC7Z")

            validated_prod_list = []
            masked_errors = 0
            for idx in range(target_calls):
                product_id = lookup_cycle[idx % len(lookup_cycle)]
                with tracer.start_as_current_span("GetProduct", kind=SpanKind.CLIENT) as product_span:
                    product_span.set_attribute("app.product.id", product_id)
                    product_span.set_attribute("app.recommendation.sequential_call_index", idx)
                    try:
                        product = product_catalog_stub.GetProduct(demo_pb2.GetProductRequest(id=product_id))
                        if product.id not in validated_prod_list and len(validated_prod_list) < max_responses:
                            validated_prod_list.append(product.id)
                    except grpc.RpcError as e:
                        masked_errors += 1
                        product_span.record_exception(e)
                        product_span.set_status(Status(StatusCode.ERROR, str(e)))
                        product_span.set_attribute("app.polarity.masked_by_caller", True)
                        logger.error(f"get_product_list: downstream GetProduct error on {product_id} masked with fallback: {e}")
                        continue

            if masked_errors > 0:
                span.set_attribute("app.recommendation.masked_downstream_errors", masked_errors)
                span.set_status(Status(StatusCode.OK))
                if not validated_prod_list:
                    validated_prod_list = prod_list or ["66VCHSJNUP", "1YMWWN1N4O"]

            return validated_prod_list or prod_list
        else:
            span.set_attribute("app.recommendation.mode", "batch")
            span.set_attribute("app.recommendation.product_count", len(prod_list))
            logger.info("get_product_list: batch mode (efficient)")
            return prod_list


def must_map_env(key: str):
    value = os.environ.get(key)
    if value is None:
        raise Exception(f'{key} environment variable must be set')
    return value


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


if __name__ == "__main__":
    service_name = must_map_env('OTEL_SERVICE_NAME')
    api.set_provider(FlagdProvider(host=os.environ.get('FLAGD_HOST', 'flagd'), port=os.environ.get('FLAGD_PORT', 8013)))
    api.add_hooks([TracingHook()])

    # Initialize Traces and Metrics
    tracer = trace.get_tracer_provider().get_tracer(service_name)
    meter = metrics.get_meter_provider().get_meter(service_name)
    rec_svc_metrics = init_metrics(meter)

    # Initialize Logs
    logger_provider = LoggerProvider(
        resource=Resource.create(
            {
                'service.name': service_name,
            }
        ),
    )
    set_logger_provider(logger_provider)
    log_exporter = OTLPLogExporter(insecure=True)
    logger_provider.add_log_record_processor(BatchLogRecordProcessor(log_exporter))
    handler = LoggingHandler(level=logging.NOTSET, logger_provider=logger_provider)

    # Attach OTLP handler to logger
    logger = logging.getLogger('main')
    logger.addHandler(handler)

    catalog_addr = must_map_env('PRODUCT_CATALOG_ADDR')
    pc_channel = grpc.insecure_channel(catalog_addr)
    product_catalog_stub = demo_pb2_grpc.ProductCatalogServiceStub(pc_channel)

    # Create gRPC server
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))

    # Add class to gRPC server
    service = RecommendationService()
    demo_pb2_grpc.add_RecommendationServiceServicer_to_server(service, server)
    health_pb2_grpc.add_HealthServicer_to_server(service, server)

    # Start server
    port = must_map_env('RECOMMENDATION_PORT')
    server.add_insecure_port(f'[::]:{port}')
    server.start()
    logger.info(f'Recommendation service started, listening on port {port}')
    server.wait_for_termination()
