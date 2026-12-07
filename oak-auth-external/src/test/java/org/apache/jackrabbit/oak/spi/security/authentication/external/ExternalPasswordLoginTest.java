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
package org.apache.jackrabbit.oak.spi.security.authentication.external;

import java.util.List;
import java.util.Map;
import javax.jcr.SimpleCredentials;
import javax.security.auth.login.AppConfigurationEntry;
import javax.security.auth.login.Configuration;
import javax.security.auth.login.LoginException;

import org.apache.jackrabbit.api.security.user.User;
import org.apache.jackrabbit.oak.api.ContentSession;
import org.apache.jackrabbit.oak.security.authentication.user.LoginModuleImpl;
import org.apache.jackrabbit.oak.spi.security.authentication.external.basic.DefaultSyncContext;
import org.apache.jackrabbit.oak.spi.security.authentication.external.impl.ExternalLoginModule;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

@RunWith(Parameterized.class)
public class ExternalPasswordLoginTest extends ExternalLoginTestBase {

    @Parameterized.Parameters(name = "externalFirst={0}")
    public static List<Object[]> parameters() {
        return List.of(new Object[]{true}, new Object[]{false});
    }

    private final boolean externalFirst;

    public ExternalPasswordLoginTest(boolean externalFirst) {
        this.externalFirst = externalFirst;
    }

    @Before
    @Override
    public void before() throws Exception {
        super.before();
        User user = getUserManager(root).createUser(USER_ID, "local-password");
        root.getTree(user.getPath()).setProperty(DefaultSyncContext.REP_EXTERNAL_ID,
                idp.getUser(USER_ID).getExternalId().getString());
        root.commit();
    }

    @Override
    protected Configuration getConfiguration() {
        return new Configuration() {
            @Override
            public AppConfigurationEntry[] getAppConfigurationEntry(String name) {
                AppConfigurationEntry external = new AppConfigurationEntry(ExternalLoginModule.class.getName(),
                        externalFirst ? AppConfigurationEntry.LoginModuleControlFlag.SUFFICIENT
                                : AppConfigurationEntry.LoginModuleControlFlag.REQUIRED, options);
                AppConfigurationEntry local = new AppConfigurationEntry(LoginModuleImpl.class.getName(),
                        externalFirst ? AppConfigurationEntry.LoginModuleControlFlag.REQUIRED
                                : AppConfigurationEntry.LoginModuleControlFlag.SUFFICIENT, Map.of());
                return externalFirst ? new AppConfigurationEntry[]{external, local}
                        : new AppConfigurationEntry[]{local, external};
            }
        };
    }

    @Test
    public void testRejectStoredLocalPassword() {
        assertThrows(LoginException.class, () -> {
            try (ContentSession ignored = login(new SimpleCredentials(USER_ID, "local-password".toCharArray()))) {
            }
        });
    }

    @Test
    public void testExternalProviderAuthentication() throws Exception {
        try (ContentSession session = login(new SimpleCredentials(USER_ID, new char[0]))) {
            assertEquals(USER_ID, session.getAuthInfo().getUserID());
        }
    }

    @Test
    public void testRejectInvalidPassword() {
        assertThrows(LoginException.class, () -> {
            try (ContentSession ignored = login(new SimpleCredentials(USER_ID, "wrong-password".toCharArray()))) {
            }
        });
    }
}
