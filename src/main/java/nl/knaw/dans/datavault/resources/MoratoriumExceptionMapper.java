/*
 * Copyright (C) 2024 DANS - Data Archiving and Networked Services (info@dans.knaw.nl)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package nl.knaw.dans.datavault.resources;

import lombok.extern.slf4j.Slf4j;
import nl.knaw.dans.datavault.core.MoratoriumException;

import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import javax.ws.rs.ext.ExceptionMapper;
import java.time.Clock;
import java.time.Duration;

import static javax.ws.rs.core.Response.Status.SERVICE_UNAVAILABLE;

/**
 * Maps a {@link MoratoriumException} to 503 Service Unavailable, with a Retry-After header (in seconds) for the end of the moratorium. A request that
 * needs the remote archive, for example to determine the state of an archived layer, cannot be handled while network actions towards the archive are
 * suspended; it is not an internal error. The moratorium itself prevents the hammer protection of the archive host from being triggered, so clients
 * should not retry before the moratorium ends.
 */
@Slf4j
public class MoratoriumExceptionMapper implements ExceptionMapper<MoratoriumException> {
    private final Clock clock;

    public MoratoriumExceptionMapper() {
        this(Clock.systemUTC());
    }

    MoratoriumExceptionMapper(Clock clock) {
        this.clock = clock;
    }

    @Override
    public Response toResponse(MoratoriumException e) {
        log.warn("Request refused: {}", e.getMessage());
        var millis = Duration.between(clock.instant(), e.getUntil()).toMillis();
        var retryAfterSeconds = Math.max(1, (millis + 999) / 1000);
        return Response.status(SERVICE_UNAVAILABLE)
            .header(HttpHeaders.RETRY_AFTER, retryAfterSeconds)
            .entity(e.getMessage())
            .type(MediaType.TEXT_PLAIN_TYPE)
            .build();
    }
}
