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
package nl.knaw.dans.datavault.config;

import com.fasterxml.jackson.annotation.JsonIgnore;
import lombok.Data;

import javax.validation.constraints.AssertTrue;
import javax.validation.constraints.NotBlank;
import javax.validation.constraints.NotNull;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * Settings for recalling a dmftar from tape before a layer is reopened. Both commands are shell commands that are run on the DMF host over ssh. They
 * may contain the same placeholders as the other DMFTAR commands, e.g., <code>${remoteDir}</code> and <code>${name}</code>.
 */
@Data
public class RecallConfig {
    /**
     * Starts the recall of all files of the dmftar from tape. It must return as soon as the recall has been requested, without waiting for the recall
     * to complete.
     */
    @NotBlank
    private String requestCommand = "find ${remoteDir}/${name} -type f -print0 | xargs -0 -r daget";

    /**
     * Reports on the DMF state of the files of the dmftar. Its output is matched against {@link #notRecalledOn}. A non-zero exit code is treated as a
     * failure, not as "not recalled". The default lists all files of the dmftar, each followed by its state in parentheses, e.g., "/path/to/file
     * (OFL)". It first checks that the dmftar exists.
     */
    @NotBlank
    private String statusCommand = "test -d ${remoteDir}/${name} && dafind ${remoteDir}/${name} -type f -print-state";

    /**
     * Java regular expressions. If any of them matches anywhere in the output of {@link #statusCommand}, the dmftar is concluded not to be completely
     * recalled yet. The defaults match (1) a file inside the dmftar that is not in one of the states REG (regular), DUL (dual-state) or MIG (being
     * migrated), i.e., that is not on disk, and (2) output that does not list any file inside the dmftar. Any other state, e.g., OFL (on tape only)
     * or a state unknown to us, therefore counts as "not recalled yet", so that a layer is never reopened too early. Other output, such as an ssh
     * warning, is ignored.
     */
    @NotNull
    private List<@NotNull String> notRecalledOn = List.of(
        "(?m)\\.dmftar/(?!.*\\((?:REG|DUL|MIG)\\)\\s*$)",
        "\\A(?![\\s\\S]*\\.dmftar/)");

    private static boolean isValidRegex(String regex) {
        try {
            Pattern.compile(regex);
            return true;
        }
        catch (PatternSyntaxException e) {
            return false;
        }
    }

    @JsonIgnore
    @AssertTrue(message = "notRecalledOn must contain valid regular expressions")
    public boolean isNotRecalledOnValidRegexes() {
        return notRecalledOn == null || notRecalledOn.stream()
            .filter(Objects::nonNull)
            .allMatch(RecallConfig::isValidRegex);
    }

    @JsonIgnore
    public List<Pattern> getNotRecalledOnPatterns() {
        return notRecalledOn.stream()
            .filter(regex -> !regex.isEmpty())
            .map(Pattern::compile)
            .toList();
    }
}
