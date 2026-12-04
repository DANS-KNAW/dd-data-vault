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
package nl.knaw.dans.datavault;

import nl.knaw.dans.datavault.api.ConsistencyCheckRequestDto;
import nl.knaw.dans.datavault.api.ConsistencyCheckResultDto;
import nl.knaw.dans.datavault.api.ImportCommandDto;
import nl.knaw.dans.datavault.api.ImportJobStatusDto;
import nl.knaw.dans.datavault.api.LayerJobDto;
import nl.knaw.dans.datavault.api.PurgeJobDto;
import nl.knaw.dans.datavault.core.ConsistencyCheck;
import nl.knaw.dans.datavault.core.ImportJob;
import nl.knaw.dans.datavault.core.LayerArchiveJob;
import nl.knaw.dans.datavault.core.PurgeJob;
import org.mapstruct.Mapper;
import org.mapstruct.Mapping;

import java.nio.file.Path;
import java.util.List;

@Mapper
public interface Conversions {
    ImportJobStatusDto convert(ImportJob job);

    List<ImportJobStatusDto> convert(List<ImportJob> jobs);

    ConsistencyCheck.Type convert(ConsistencyCheckRequestDto.TypeEnum type);

    ConsistencyCheckResultDto convert(ConsistencyCheck check);

    LayerJobDto convert(LayerArchiveJob job);

    @Mapping(target = "layersToRearchive", source = "layersToRearchiveList")
    @Mapping(target = "emptyLayers", source = "emptyLayersList")
    // The generated fluent removeXxxItem methods look like setters to MapStruct; the lists are mapped through their setters above
    @Mapping(target = "removeLayersToRearchiveItem", ignore = true)
    @Mapping(target = "removeEmptyLayersItem", ignore = true)
    PurgeJobDto convert(PurgeJob job);

    // The following properties are ignored because they are either auto-generated or set by the application logic
    @Mapping(target = "id", ignore = true)
    @Mapping(target = "created", ignore = true)
    @Mapping(target = "started", ignore = true)
    @Mapping(target = "finished", ignore = true)
    @Mapping(target = "status", ignore = true)
    @Mapping(target = "message", ignore = true)
    ImportJob convert(ImportCommandDto command);

    default String convert(Path path) {
        return path.toString();
    }
}
