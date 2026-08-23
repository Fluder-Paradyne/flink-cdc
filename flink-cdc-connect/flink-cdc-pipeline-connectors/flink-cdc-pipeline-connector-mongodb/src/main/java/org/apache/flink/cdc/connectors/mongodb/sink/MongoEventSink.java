/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.cdc.connectors.mongodb.sink;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.cdc.common.event.Event;

import java.io.Serializable;
import java.time.ZoneId;

/** Flink Sink V2 that writes CDC {@link Event}s to MongoDB. */
public class MongoEventSink implements Sink<Event>, Serializable {

    private static final long serialVersionUID = 1L;

    private final MongoSinkSettings settings;
    private final ZoneId zoneId;

    public MongoEventSink(MongoSinkSettings settings, ZoneId zoneId) {
        this.settings = settings;
        this.zoneId = zoneId;
    }

    @Override
    public SinkWriter<Event> createWriter(InitContext context) {
        return new MongoEventSinkWriter(settings, zoneId);
    }
}
