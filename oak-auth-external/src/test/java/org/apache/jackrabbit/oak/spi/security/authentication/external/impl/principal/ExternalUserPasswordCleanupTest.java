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

import java.security.Principal;
import java.util.List;
import java.util.Set;
import javax.jcr.SimpleCredentials;

import org.apache.jackrabbit.api.security.user.Authorizable;
import org.apache.jackrabbit.oak.api.Root;
import org.apache.jackrabbit.oak.api.Tree;
import org.apache.jackrabbit.oak.api.Type;
import org.apache.jackrabbit.oak.spi.commit.CommitHook;
import org.apache.jackrabbit.oak.spi.commit.MoveTracker;
import org.apache.jackrabbit.oak.spi.commit.ValidatorProvider;
import org.apache.jackrabbit.oak.spi.security.SecurityProvider;
import org.apache.jackrabbit.oak.spi.security.authentication.external.ExternalLoginTestBase;
import org.apache.jackrabbit.oak.spi.security.authentication.external.TestSecurityProvider;
import org.apache.jackrabbit.oak.spi.security.user.util.PasswordUtil;
import org.jetbrains.annotations.NotNull;
import org.junit.Test;

import static org.apache.jackrabbit.JcrConstants.JCR_PRIMARYTYPE;
import static org.apache.jackrabbit.oak.spi.security.authentication.external.impl.ExternalIdentityConstants.REP_EXTERNAL_ID;
import static org.apache.jackrabbit.oak.spi.security.user.UserConstants.NT_REP_PASSWORD;
import static org.apache.jackrabbit.oak.spi.security.user.UserConstants.REP_PASSWORD;
import static org.apache.jackrabbit.oak.spi.security.user.UserConstants.REP_PASSWORD_LAST_MODIFIED;
import static org.apache.jackrabbit.oak.spi.security.user.UserConstants.REP_PWD;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * Verifies that legacy passwords of external users are removed through the regular commit
 * pipeline, which requires the cleanup to run after the user validator.
 */
public class ExternalUserPasswordCleanupTest extends ExternalLoginTestBase {

    private boolean legacyContent = true;
    private String externalUserPath;

    public ExternalUserPasswordCleanupTest() {
        externalPrincipalConfiguration = new ExternalPrincipalConfiguration() {
            @Override
            public @NotNull List<? extends ValidatorProvider> getValidators(@NotNull String workspaceName,
                                                                             @NotNull Set<Principal> principals,
                                                                             @NotNull MoveTracker moveTracker) {
                return legacyContent ? List.of() : super.getValidators(workspaceName, principals, moveTracker);
            }

            @Override
            public @NotNull List<? extends CommitHook> getCommitHooks(@NotNull String workspaceName) {
                return legacyContent ? List.of() : super.getCommitHooks(workspaceName);
            }
        };
    }

    @Override
    protected @NotNull SecurityProvider getSecurityProvider() {
        // the anonymous configuration subclass has no OSGi metadata, so it is used with its default parameters
        if (securityProvider == null) {
            securityProvider = TestSecurityProvider.newTestSecurityProvider(getSecurityConfigParameters(), externalPrincipalConfiguration);
        }
        return securityProvider;
    }

    @Override
    public void before() throws Exception {
        super.before();
        login(new SimpleCredentials(USER_ID, new char[0])).close();

        Root systemRoot = getSystemRoot();
        systemRoot.refresh();
        Authorizable user = getUserManager(systemRoot).getAuthorizable(USER_ID);
        assertNotNull(user);
        externalUserPath = user.getPath();

        // simulate content created before the validation was enforced
        Tree userTree = systemRoot.getTree(externalUserPath);
        userTree.setProperty(REP_PASSWORD, PasswordUtil.buildPasswordHash("password"));
        Tree pwd = userTree.addChild(REP_PWD);
        pwd.setProperty(JCR_PRIMARYTYPE, NT_REP_PASSWORD, Type.NAME);
        pwd.setProperty(REP_PASSWORD_LAST_MODIFIED, 1L);
        systemRoot.commit();
        legacyContent = false;

        root.refresh();
        assertTrue(root.getTree(externalUserPath).hasProperty(REP_PASSWORD));
    }

    @Test
    public void testUnrelatedChangeRemovesLegacyPassword() throws Exception {
        Tree user = root.getTree(externalUserPath);
        user.setProperty("description", "updated");
        root.commit();

        user = root.getTree(externalUserPath);
        assertFalse(user.hasProperty(REP_PASSWORD));
        assertFalse(user.hasChild(REP_PWD));
        assertTrue(user.hasProperty(REP_EXTERNAL_ID));
        assertEquals("updated", user.getProperty("description").getValue(Type.STRING));
    }
}
