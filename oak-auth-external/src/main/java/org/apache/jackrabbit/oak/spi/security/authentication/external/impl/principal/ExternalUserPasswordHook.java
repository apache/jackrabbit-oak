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
package org.apache.jackrabbit.oak.spi.security.authentication.external.impl.principal;

import org.apache.jackrabbit.oak.commons.PathUtils;
import org.apache.jackrabbit.oak.spi.commit.CommitInfo;
import org.apache.jackrabbit.oak.spi.commit.PostValidationHook;
import org.apache.jackrabbit.oak.spi.state.DefaultNodeStateDiff;
import org.apache.jackrabbit.oak.spi.state.NodeBuilder;
import org.apache.jackrabbit.oak.spi.state.NodeState;
import org.apache.jackrabbit.oak.spi.state.NodeStateUtils;
import org.jetbrains.annotations.NotNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.jackrabbit.JcrConstants.JCR_PRIMARYTYPE;
import static org.apache.jackrabbit.oak.plugins.memory.EmptyNodeState.EMPTY_NODE;
import static org.apache.jackrabbit.oak.spi.security.authentication.external.impl.ExternalIdentityConstants.REP_EXTERNAL_ID;
import static org.apache.jackrabbit.oak.spi.security.user.UserConstants.NT_REP_USER;
import static org.apache.jackrabbit.oak.spi.security.user.UserConstants.REP_AUTHORIZABLE_ID;
import static org.apache.jackrabbit.oak.spi.security.user.UserConstants.REP_PASSWORD;
import static org.apache.jackrabbit.oak.spi.security.user.UserConstants.REP_PWD;

/**
 * {@code PostValidationHook} removing local passwords from external users that are
 * added or modified in a commit below the configured user root. It must run after
 * validation, because removing {@code rep:password} is rejected by the default user validator.
 */
class ExternalUserPasswordHook implements PostValidationHook {

    private static final Logger log = LoggerFactory.getLogger(ExternalUserPasswordHook.class);

    private final String userRootPath;

    ExternalUserPasswordHook(@NotNull String userRootPath) {
        this.userRootPath = userRootPath;
    }

    @NotNull
    @Override
    public NodeState processCommit(NodeState before, NodeState after, CommitInfo info) {
        NodeBuilder builder = after.builder();
        after.compareAgainstBaseState(before, new Diff(builder, PathUtils.ROOT_PATH));
        return builder.getNodeState();
    }

    private final class Diff extends DefaultNodeStateDiff {

        private final NodeBuilder builder;
        private final String path;

        private Diff(@NotNull NodeBuilder builder, @NotNull String path) {
            this.builder = builder;
            this.path = path;
        }

        @Override
        public boolean childNodeAdded(String name, NodeState after) {
            return childNodeChanged(name, EMPTY_NODE, after);
        }

        @Override
        public boolean childNodeChanged(String name, NodeState before, NodeState after) {
            String childPath = PathUtils.concat(path, name);
            if (NodeStateUtils.isHidden(name) || !isRelevant(childPath)) {
                return true;
            }
            NodeBuilder child = builder.getChildNode(name);
            if (!NT_REP_USER.equals(after.getName(JCR_PRIMARYTYPE))) {
                return after.compareAgainstBaseState(before, new Diff(child, childPath));
            }
            if (after.hasProperty(REP_EXTERNAL_ID) && (after.hasProperty(REP_PASSWORD) || after.hasChildNode(REP_PWD))) {
                child.removeProperty(REP_PASSWORD);
                child.getChildNode(REP_PWD).remove();
                log.warn("Removed local password of external user '{}'.", after.getString(REP_AUTHORIZABLE_ID));
            }
            // users cannot contain other authorizables
            return true;
        }

        private boolean isRelevant(@NotNull String childPath) {
            return PathUtils.isAncestor(childPath, userRootPath) || PathUtils.isAncestor(userRootPath, childPath)
                    || userRootPath.equals(childPath);
        }
    }
}
