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

/**
 * Thrown when the thread that runs an external command, or waits to retry one, is interrupted. A running command has then been stopped (see
 * {@link InterruptibleExecution}). The interrupted status of the thread is set when this exception is thrown.
 */
public class CommandInterruptedException extends IllegalStateException {
    public CommandInterruptedException(String message) {
        super(message);
    }

    public CommandInterruptedException(String message, Throwable cause) {
        super(message, cause);
    }
}
