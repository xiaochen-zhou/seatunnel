/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.engine.server.rest.servlet;

import org.apache.seatunnel.engine.common.exception.JobNotFoundException;
import org.apache.seatunnel.engine.server.rest.service.JobMetricsRestService;

import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.spi.impl.NodeEngineImpl;

import javax.servlet.ServletException;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import java.io.IOException;

public class JobMetricsServlet extends BaseServlet {

    private final JobMetricsRestService restService;

    public JobMetricsServlet(NodeEngineImpl nodeEngine) {
        this(nodeEngine, new JobMetricsRestService(nodeEngine));
    }

    public JobMetricsServlet(NodeEngineImpl nodeEngine, JobMetricsRestService restService) {
        super(nodeEngine);
        this.restService = restService;
    }

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse resp)
            throws ServletException, IOException {
        long jobId = parseJobId(req.getPathInfo());
        String role = req.getParameter("role");
        String prefix = req.getParameter("prefix");
        try {
            writeJson(resp, restService.getJobMetrics(jobId, role, prefix));
        } catch (JobNotFoundException e) {
            writeJson(
                    resp,
                    new JsonObject()
                            .add("status", "fail")
                            .add("message", "Job " + jobId + " not found"),
                    HttpServletResponse.SC_NOT_FOUND);
        } catch (JobMetricsRestService.MasterUnavailableException e) {
            writeJson(
                    resp,
                    new JsonObject()
                            .add("status", "fail")
                            .add(
                                    "message",
                                    "Master node is temporarily unavailable, please retry."),
                    HttpServletResponse.SC_SERVICE_UNAVAILABLE);
        }
    }

    private static long parseJobId(String pathInfo) {
        if (pathInfo == null || pathInfo.length() <= 1 || pathInfo.indexOf('/', 1) >= 0) {
            throw new IllegalArgumentException("The jobId must be a single positive integer.");
        }
        String raw = pathInfo.substring(1);
        long jobId;
        try {
            jobId = Long.parseLong(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid jobId: " + raw, e);
        }
        if (jobId <= 0L) {
            throw new IllegalArgumentException("The jobId must be positive: " + raw);
        }
        return jobId;
    }
}
