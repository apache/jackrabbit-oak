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
package org.apache.jackrabbit.oak.security.user;

import org.apache.jackrabbit.oak.AbstractSecurityTest;
import org.apache.jackrabbit.oak.spi.security.authentication.Authentication;
import org.apache.jackrabbit.oak.spi.toggle.FeatureToggle;
import org.apache.sling.testing.mock.osgi.MockOsgi;
import org.apache.sling.testing.mock.osgi.junit.OsgiContext;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;

import javax.jcr.SimpleCredentials;
import javax.security.auth.login.FailedLoginException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class UserAuthenticationFactoryImplTest extends AbstractSecurityTest {

    @Rule
    public final OsgiContext context = new OsgiContext();

    private String userId;
    private UserAuthenticationFactoryImpl factory;

    @Before
    public void before() throws Exception {
        super.before();
        factory = new UserAuthenticationFactoryImpl();
        userId = getTestUser().getID();
    }

    @Test
    public void testGetAuthentication() {
        Authentication authentication = factory.getAuthentication(getUserConfiguration(), root, userId);
        assertNotNull(authentication);
        assertTrue(authentication instanceof UserAuthentication);
    }

    @Test
    public void testExternalUserLocalLoginFeature() throws Exception {
        root.getTree(getTestUser().getPath()).setProperty("rep:externalId", userId + ";idp");
        root.commit();
        SimpleCredentials credentials = new SimpleCredentials(userId, userId.toCharArray());
        assertThrows(FailedLoginException.class,
                () -> factory.getAuthentication(getUserConfiguration(), root, userId).authenticate(credentials));

        context.registerInjectActivateService(factory);
        FeatureToggle toggle = context.getService(FeatureToggle.class);
        assertNotNull(toggle);
        assertEquals(UserAuthenticationFactoryImpl.EXTERNAL_USER_LOCAL_LOGIN_TOGGLE, toggle.getName());
        assertFalse(toggle.isEnabled());
        Authentication authentication = factory.getAuthentication(getUserConfiguration(), root, userId);
        assertThrows(FailedLoginException.class, () -> authentication.authenticate(credentials));

        toggle.setEnabled(true);
        assertTrue(authentication.authenticate(credentials));
        assertThrows(FailedLoginException.class,
                () -> authentication.authenticate(new SimpleCredentials(userId, "wrong-password".toCharArray())));

        toggle.setEnabled(false);
        assertThrows(FailedLoginException.class,
                () -> factory.getAuthentication(getUserConfiguration(), root, userId).authenticate(credentials));

        MockOsgi.deactivate(factory, context.bundleContext());
        assertNull(context.getService(FeatureToggle.class));
        assertThrows(FailedLoginException.class,
                () -> factory.getAuthentication(getUserConfiguration(), root, userId).authenticate(credentials));
    }

    @Test
    public void testDeactivateWithoutActivation() {
        MockOsgi.deactivate(factory, context.bundleContext());
        assertNull(context.getService(FeatureToggle.class));
    }
}
