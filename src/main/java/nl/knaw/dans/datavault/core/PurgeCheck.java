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
package nl.knaw.dans.datavault.core;

import java.util.List;

/**
 * Whether an object can be purged, or the outcome of a purge.
 *
 * @param problem the first problem found, or {@link Problem#NONE}
 * @param layers  for {@link Problem#NONE}: the layers that contain the object (before a purge) or that were changed by the purge, other than the top
 *                layer (after a purge); for {@link Problem#LAYERS_NOT_OPEN}: the layers that contain the object but are not OPEN; otherwise empty
 */
public record PurgeCheck(Problem problem, List<Long> layers) {
    public enum Problem {
        NONE,
        NOT_FOUND,
        NOT_BLOCKED,
        LAYERS_NOT_OPEN
    }

    public static PurgeCheck ok(List<Long> layers) {
        return new PurgeCheck(Problem.NONE, List.copyOf(layers));
    }

    public static PurgeCheck notFound() {
        return new PurgeCheck(Problem.NOT_FOUND, List.of());
    }

    public static PurgeCheck notBlocked() {
        return new PurgeCheck(Problem.NOT_BLOCKED, List.of());
    }

    public static PurgeCheck layersNotOpen(List<Long> layers) {
        return new PurgeCheck(Problem.LAYERS_NOT_OPEN, List.copyOf(layers));
    }

    public boolean isOk() {
        return problem == Problem.NONE;
    }

    /**
     * Returns a description of the problem and how to resolve it.
     *
     * @param objectId the id of the object
     * @return the description; null if there is no problem
     */
    public String describe(String objectId) {
        return switch (problem) {
            case NONE -> null;
            case NOT_FOUND -> "Object not found: " + objectId;
            case NOT_BLOCKED -> "Object " + objectId + " is not blocked; block it first with 'ocfl block-object " + objectId + "'";
            case LAYERS_NOT_OPEN ->
                "Not every layer that contains object " + objectId + " is OPEN; reopen these layers first (e.g., with 'layer reopen --for-object "
                    + objectId + "'): " + layers;
        };
    }
}
