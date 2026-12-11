#
# Copyright 2020 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# Build rules for some utilties used in schema processing.

load("@rules_cc//cc:cc_library.bzl", "cc_library")
load("@rules_cc//cc:cc_test.bzl", "cc_test")

package(
    default_visibility = ["//:__subpackages__"],
)

licenses(["notice"])

cc_library(
    name = "ddl_type_conversion",
    srcs = ["ddl_type_conversion.cc"],
    hdrs = ["ddl_type_conversion.h"],
    deps = [
        "//backend/schema/catalog:proto_bundle",
        "//backend/schema/ddl:operations_cc_proto",
        "//third_party/spanner_pg/catalog:spangres_type",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:statusor",
        "@com_google_googlesql//googlesql/base:ret_check",
        "@com_google_googlesql//googlesql/public:type",
        "@com_google_protobuf//:protobuf",
    ],
)

cc_test(
    name = "ddl_type_conversion_test",
    srcs = ["ddl_type_conversion_test.cc"],
    deps = [
        ":ddl_type_conversion",
        "//backend/schema/catalog:proto_bundle",
        "//backend/schema/ddl:operations_cc_proto",
        "//tests/common:proto_matchers",
        "//third_party/spanner_pg/catalog:spangres_type",
        "//third_party/spanner_pg/src/backend:backend_with_shims",
        "@com_github_google_benchmark//:benchmark",
        "@com_github_grpc_grpc//:grpc++",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:statusor",
        "@com_google_googlesql//googlesql/base/testing:status_matchers",
        "@com_google_googlesql//googlesql/public:type",
        "@com_google_googletest//:gtest_main",
        "@com_google_protobuf//:protobuf",
    ],
)

cc_library(
    name = "global_schema_names",
    srcs = [
        "global_schema_names.cc",
    ],
    hdrs = [
        "global_schema_names.h",
    ],
    deps = [
        "//backend/common:case",
        "//backend/schema/catalog:schema",
        "//common:errors",
        "//common:limits",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:statusor",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/strings:str_format",
        "@com_google_farmhash//:farmhash_fingerprint",
    ],
)

cc_test(
    name = "global_schema_names_test",
    srcs = [
        "global_schema_names_test.cc",
    ],
    deps = [
        ":global_schema_names",
        "//common:errors",
        "//common:limits",
        "//tests/common:proto_matchers",
        "//third_party/spanner_pg/src/backend:backend_with_shims",
        "@com_github_google_benchmark//:benchmark",
        "@com_github_grpc_grpc//:grpc++",
        "@com_google_googlesql//googlesql/base/testing:status_matchers",
        "@com_google_googletest//:gtest_main",
    ],
)

cc_library(
    name = "sql_expression_validators",
    srcs = ["sql_expression_validators.cc"],
    hdrs = ["sql_expression_validators.h"],
    deps = [
        "//backend/query:analyzer_options",
        "//backend/query:catalog",
        "//backend/query:function_catalog",
        "//backend/query:query_context",
        "//backend/query:query_validator",
        "//backend/query:queryable_column",
        "//backend/query:queryable_table",
        "//backend/query:queryable_view",
        "//backend/schema/catalog:schema",
        "//backend/schema/ddl:operations_cc_proto",
        "//backend/schema/graph:schema_node",
        "//common:errors",
        "//common:limits",
        "@com_google_absl//absl/container:flat_hash_set",
        "@com_google_absl//absl/memory",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/strings",
        "@com_google_googlesql//googlesql/base:ret_check",
        "@com_google_googlesql//googlesql/base:status",
        "@com_google_googlesql//googlesql/public:analyzer",
        "@com_google_googlesql//googlesql/public:analyzer_options",
        "@com_google_googlesql//googlesql/public:catalog",
        "@com_google_googlesql//googlesql/public:function",
        "@com_google_googlesql//googlesql/public:language_options",
        "@com_google_googlesql//googlesql/public:simple_catalog",
        "@com_google_googlesql//googlesql/public:type",
        "@com_google_googlesql//googlesql/resolved_ast",
        "@com_google_googlesql//googlesql/resolved_ast:resolved_node_kind_cc_proto",
        "@com_google_protobuf//:protobuf_lite",
    ],
)

cc_library(
    name = "schema_updater",
    srcs = [
        "schema_updater.cc",
    ],
    hdrs = [
        "schema_updater.h",
    ],
    deps = [
        ":ddl_type_conversion",
        ":global_schema_names",
        ":schema_validation_context",
        ":sql_expression_validators",
        "//backend/common:case",
        "//backend/common:ids",
        "//backend/common:utils",
        "//backend/database/pg_oid_assigner",
        "//backend/datamodel:types",
        "//backend/query:analyzer_options",
        "//backend/query:catalog",
        "//backend/query:function_catalog",
        "//backend/schema/backfills:schema_backfillers",
        "//backend/schema/builders:schema_builders",
        "//backend/schema/catalog:proto_bundle",
        "//backend/schema/catalog:schema",
        "//backend/schema/ddl:operations_cc_proto",
        "//backend/schema/graph:schema_graph",
        "//backend/schema/graph:schema_graph_editor",
        "//backend/schema/graph:schema_node",
        "//backend/schema/parser:ddl_parser",
        "//backend/schema/verifiers:check_constraint_verifiers",
        "//backend/schema/verifiers:foreign_key_verifiers",
        "//backend/schema/verifiers:interleaving_verifiers",
        "//backend/storage",
        "//common:constants",
        "//common:errors",
        "//common:feature_flags",
        "//common:limits",
        "//third_party/spanner_pg/ddl:ddl_translator",
        "//third_party/spanner_pg/ddl:pg_to_spanner_ddl_translator",
        "//third_party/spanner_pg/ddl:spangres_direct_schema_printer_impl",
        "//third_party/spanner_pg/ddl:spangres_schema_printer",
        "//third_party/spanner_pg/interface:emulator_parser",
        "//third_party/spanner_pg/interface:interfaces_with_stub_implementations",
        "//third_party/spanner_pg/interface:parser_interface",
        "//third_party/spanner_pg/shims:error_shim",
        "//third_party/spanner_pg/shims:memory_context_pg_arena",
        "@com_google_absl//absl/algorithm:container",
        "@com_google_absl//absl/container:flat_hash_map",
        "@com_google_absl//absl/container:flat_hash_set",
        "@com_google_absl//absl/flags:flag",
        "@com_google_absl//absl/functional:function_ref",
        "@com_google_absl//absl/log",
        "@com_google_absl//absl/random",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:statusor",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/strings:str_format",
        "@com_google_absl//absl/time",
        "@com_google_absl//absl/types:span",
        "@com_google_googleapis//google/spanner/admin/database/v1:database_cc_proto",
        "@com_google_googlesql//googlesql/base:ret_check",
        "@com_google_googlesql//googlesql/public:analyzer",
        "@com_google_googlesql//googlesql/public:analyzer_options",
        "@com_google_googlesql//googlesql/public:analyzer_output",
        "@com_google_googlesql//googlesql/public:catalog",
        "@com_google_googlesql//googlesql/public:function",
        "@com_google_googlesql//googlesql/public:function_cc_proto",
        "@com_google_googlesql//googlesql/public:options_cc_proto",
        "@com_google_googlesql//googlesql/public:simple_catalog",
        "@com_google_googlesql//googlesql/public:type",
        "@com_google_googlesql//googlesql/public/functions:uuid",
        "@com_google_googlesql//googlesql/resolved_ast",
        "@com_google_googlesql//googlesql/resolved_ast:resolved_node_kind_cc_proto",
        "@com_google_protobuf//:protobuf_lite",
    ],
)

cc_test(
    name = "schema_updater_test",
    srcs = ["schema_updater_test.cc"],
    args = [
        "--spangres_use_emulator_jsonb_type=true",
        "--spangres_use_emulator_numeric_type=true",
        "--spangres_use_emulator_oid_type=true",
        "--spangres_enable_remote_udf=true",
    ],
    shard_count = 30,
    deps = [
        "//backend/schema/updater/schema_updater_tests",
        "//backend/schema/updater/schema_updater_tests:proto_bundle_tests",
        "//tests/common:proto_matchers",
        "@com_github_google_benchmark//:benchmark",
        "@com_github_grpc_grpc//:grpc++",
        "@com_google_googlesql//googlesql/base/testing:status_matchers",
        "@com_google_googletest//:gtest",
    ],
)

cc_library(
    name = "schema_validation_context",
    hdrs = ["schema_validation_context.h"],
    deps = [
        "//backend/query:analyzer_options",
        "//backend/schema/catalog:proto_bundle",
        "//backend/schema/graph:schema_graph",
        "//backend/schema/graph:schema_node",
        "//backend/storage",
        "@com_google_absl//absl/container:flat_hash_set",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/time",
        "@com_google_googlesql//googlesql/public:type",
    ],
)

cc_library(
    name = "scoped_schema_change_lock",
    hdrs = ["scoped_schema_change_lock.h"],
    deps = [
        "//backend/common:ids",
        "//backend/datamodel:key_range",
        "//backend/locking:manager",
        "//common:errors",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:statusor",
        "@com_google_absl//absl/time",
    ],
)
