/*
 * restless-alfresco - Alfresco repository services over gRPC
 * Copyright (C) 2026 Saidone
 * SPDX-License-Identifier: GPL-3.0-only
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License, version 3,
 * as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program. If not, see <https://www.gnu.org/licenses/>.
 */

package org.saidone.restless.sdk;

import lombok.experimental.UtilityClass;
import feign.FeignException;
import feign.Request;
import feign.Response;
import feign.codec.ErrorDecoder;
import java.lang.reflect.UndeclaredThrowableException;
import io.grpc.StatusRuntimeException;
import lombok.val;

import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.List;
import java.util.Map;

/** Maps transport status to the SDK's default Feign exception hierarchy without exposing server details. */
@UtilityClass
final class SdkErrors {


    static FeignException notImplemented(String operation) {
        return error(operation, 501, "Operation or options not implemented by restless-alfresco");
    }

    static FeignException invalid(String operation) {
        return error(operation, 400, "Invalid request parameters");
    }

    /**
     * Builds a 416 for an unsatisfiable download range.
     *
     * @param operation SDK method key
     * @param contentRange Content-Range value when the full length is known, or null
     * @param decoder optional error decoder
     * @return exception for the SDK caller
     */
    static RuntimeException rangeNotSatisfiable(String operation, String contentRange, ErrorDecoder decoder) {
        return decode(operation, response(operation, 416, "Requested byte range is not satisfiable", contentRange), decoder);
    }

    /**
     * Maps a gRPC status to a sanitized Feign response, optionally invoking the SDK's error decoder.
     *
     * @param operation SDK method key
     * @param failure gRPC failure to translate
     * @param decoder optional error decoder
     * @return exception for the SDK caller
     */
    static RuntimeException from(String operation, StatusRuntimeException failure, ErrorDecoder decoder) {
        val status = switch (failure.getStatus().getCode()) {
            case INVALID_ARGUMENT, OUT_OF_RANGE -> 400;
            case UNAUTHENTICATED -> operation.equals("AuthenticationApi#createTicket") ? 403 : 401;
            case PERMISSION_DENIED -> 403;
            case NOT_FOUND -> 404;
            case ALREADY_EXISTS, ABORTED -> 409;
            case FAILED_PRECONDITION -> switch (operation) {
                case "NodesApi#deleteNode" -> 409;
                case "VersionsApi#deleteVersion", "VersionsApi#revertVersion", "NodesApi#createAssociation" -> 422;
                default -> 412;
            };
            case RESOURCE_EXHAUSTED -> 429;
            case UNIMPLEMENTED -> 501;
            case UNAVAILABLE -> 503;
            case DEADLINE_EXCEEDED -> 504;
            default -> 500;
        };
        return decode(operation, response(operation, status, "restless-alfresco repository call failed", null), decoder);
    }

    private static FeignException error(String operation, int status, String summary) {
        return FeignException.errorStatus(operation, response(operation, status, summary, null));
    }

    private static RuntimeException decode(String operation, Response response, ErrorDecoder decoder) {
        if (decoder == null)
            return FeignException.errorStatus(operation, response);
        val decoded = decoder.decode(operation, response);
        if (decoded == null)
            return FeignException.errorStatus(operation, response);
        if (decoded instanceof RuntimeException runtime)
            return runtime;
        return new UndeclaredThrowableException(decoded);
    }

    private static Response response(String operation, int status, String summary, String contentRange) {
        val headers = contentRange == null ? Map.<String, Collection<String>>of("Content-Type", List.of("application/json"))
                : Map.<String, Collection<String>>of("Content-Type", List.of("application/json"), "Content-Range", List.of(contentRange));
        val name = operation.substring(operation.lastIndexOf('#') + 1);
        val method = name.startsWith("get") || name.startsWith("list") || name.equals("validateTicket") ? Request.HttpMethod.GET
                : name.startsWith("delete") ? Request.HttpMethod.DELETE
                : name.startsWith("update") ? Request.HttpMethod.PUT : Request.HttpMethod.POST;
        val request = Request.create(method, String.format("grpc://restless/sdk/%s", operation.replace('#', '/')),
                Map.of(), new byte[0], StandardCharsets.UTF_8, null);
        val body = String.format("{\"error\":{\"statusCode\":%s,\"briefSummary\":\"%s\"}}", status, summary);
        return Response.builder().request(request).status(status)
                .reason(summary).headers(headers)
                .body(body, StandardCharsets.UTF_8).build();
    }
}
