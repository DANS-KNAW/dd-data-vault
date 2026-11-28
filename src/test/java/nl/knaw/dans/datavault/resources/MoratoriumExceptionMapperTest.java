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

import nl.knaw.dans.datavault.core.MoratoriumException;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.assertj.core.api.Assertions.assertThat;

public class MoratoriumExceptionMapperTest {
    private static final Instant NOW = Instant.parse("2026-11-28T19:00:00Z");
    private final MoratoriumExceptionMapper mapper = new MoratoriumExceptionMapper(Clock.fixed(NOW, ZoneOffset.UTC));

    @Test
    public void maps_to_503_with_the_seconds_until_the_end_of_the_moratorium_rounded_up() {
        var response = mapper.toResponse(new MoratoriumException(NOW.plusMillis(90_500)));

        assertThat(response.getStatus()).isEqualTo(503);
        assertThat(response.getHeaderString("Retry-After")).isEqualTo("91");
        assertThat(response.getMediaType().toString()).isEqualTo("text/plain");
        assertThat(response.getEntity()).asString().contains("suspended until 2026-11-28T19:01:30.500Z");
    }

    @Test
    public void retry_after_is_at_least_one_second_when_the_moratorium_has_just_ended() {
        assertThat(mapper.toResponse(new MoratoriumException(NOW.minusSeconds(5))).getHeaderString("Retry-After")).isEqualTo("1");
    }
}
