/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.jackrabbit.oak.namepath.impl;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import javax.jcr.RepositoryException;

import org.apache.jackrabbit.oak.namepath.NameMapper;
import org.apache.jackrabbit.oak.plugins.memory.EmptyNodeState;
import org.apache.jackrabbit.oak.plugins.name.Namespaces;
import org.apache.jackrabbit.oak.plugins.tree.factories.RootFactory;
import org.apache.jackrabbit.oak.spi.state.NodeBuilder;
import org.junit.Test;

public class GlobalNameMapperTest {

    private static final Map<String, String> NAMESPACES = Map.of(
            "jcr", "http://www.jcp.org/jcr/1.0",
            "nt", "http://www.jcp.org/jcr/nt/1.0",
            "mix", "http://www.jcp.org/jcr/mix/1.0",
            "foo", "http://www.example.com/foo",
            "quu", "http://www.example.com/quu");

    private NameMapper mapper = new GlobalNameMapper(NAMESPACES);

    @Test
    public void testEmptyPrefixInNsData() {
        NodeBuilder b = EmptyNodeState.EMPTY_NODE.builder();
        b.child("jcr:system").child("rep:namespaces").child("rep:nsdata")
                .setProperty(Namespaces.encodeUri("urn:test"), "");
        GlobalNameMapper m = new GlobalNameMapper(b.getNodeState());
        assertNull(m.getOakPrefixOrNull("urn:test"));
        assertNull(m.getOakNameOrNull("{urn:test}status"));
        assertEquals("", m.getOakPrefixOrNull(""));
        assertEquals("foo", m.getOakNameOrNull("{}foo"));

        for (String bad : new String[] {"", ":x", "a:b", "x/", " a", "a ", "{}", "{internal}"}) {
            NodeBuilder nb = EmptyNodeState.EMPTY_NODE.builder();
            nb.child("jcr:system").child("rep:namespaces").child("rep:nsdata")
                    .setProperty(Namespaces.encodeUri("urn:test"), bad);
            GlobalNameMapper gm = new GlobalNameMapper(nb.getNodeState());
            assertNull(bad, gm.getOakPrefixOrNull("urn:test"));
            assertNull(bad, gm.getOakNameOrNull("{urn:test}status"));
        }
    }

    @Test
    public void testDigitLeadingPrefixBackwardsCompatible() {
        NodeBuilder nb = EmptyNodeState.EMPTY_NODE.builder();
        nb.child("jcr:system").child("rep:namespaces").child("rep:nsdata")
                .setProperty(Namespaces.encodeUri("urn:test"), "1ns");
        GlobalNameMapper gm = new GlobalNameMapper(nb.getNodeState());
        assertEquals("1ns", gm.getOakPrefixOrNull("urn:test"));
        assertEquals("1ns:status", gm.getOakNameOrNull("{urn:test}status"));
    }

    @Test
    public void testEmptyPrefixInNsDataLocalMapping() {
        NodeBuilder b = EmptyNodeState.EMPTY_NODE.builder();
        b.child("jcr:system").child("rep:namespaces").child("rep:nsdata")
                .setProperty(Namespaces.encodeUri("urn:test"), "");
        LocalNameMapper m = new LocalNameMapper(
                RootFactory.createReadOnlyRoot(b.getNodeState()), Map.of("p", "urn:test"));
        assertNull(m.getOakNameOrNull("p:status"));
    }

    @Test
    public void testEmptyName() throws RepositoryException {
        assertEquals("", mapper.getJcrName(""));
        assertEquals("", mapper.getOakNameOrNull(""));
        assertEquals("", mapper.getOakName(""));
        assertEquals("{}", mapper.getExpandedJcrName(""));
    }


    @Test
    public void testSimpleNames() throws RepositoryException {
        List<String> simpleNames = new ArrayList<String>();
        simpleNames.add("foo");
        simpleNames.add(" foo ");
        simpleNames.add("foo.bar");
        simpleNames.add(".");
        simpleNames.add("..");
        simpleNames.add("/");
        simpleNames.add(" ");

        for (String name : simpleNames) {
            assertEquals(name, mapper.getOakNameOrNull(name));
            assertEquals(name, mapper.getOakName(name));
            assertEquals(name, mapper.getJcrName(name));
        }
    }

    @Test
    public void testExpandedNames() throws RepositoryException {
        Map<String, String> jcrToOak = new HashMap<String, String>();
        jcrToOak.put("{}foo", "foo");
        jcrToOak.put("{foo", "{foo");
        jcrToOak.put("{foo}", "{foo}");
        jcrToOak.put("{0} foo", "{0} foo"); // OAK-509
        jcrToOak.put("{", "{");
        jcrToOak.put("{http://www.jcp.org/jcr/nt/1.0}base", "nt:base");
        jcrToOak.put("{http://www.example.com/foo}bar", "foo:bar");
        jcrToOak.put("{http://www.example.com/quu}bar", "quu:bar");

        for (String jcrName : jcrToOak.keySet()) {
            assertEquals(jcrToOak.get(jcrName), mapper.getOakNameOrNull(jcrName));
            assertEquals(jcrToOak.get(jcrName), mapper.getOakName(jcrName));
            if (GlobalNameMapper.isExpandedName(jcrName)) {
                assertEquals(jcrName, mapper.getExpandedJcrName(jcrToOak.get(jcrName)));
            } else {
                assertEquals("{}"+jcrName, mapper.getExpandedJcrName(jcrToOak.get(jcrName)));
            }
        }

        assertNull(mapper.getOakNameOrNull("{http://www.example.com/bar}bar"));
        try {
            mapper.getOakName("{http://www.example.com/bar}bar");
            fail("RepositoryException expected");
        } catch (RepositoryException e) {
            // successs
        }
    }

    @Test
    public void testPrefixedNames() throws RepositoryException {
        Map<String, String> prefixedToExpanded = new HashMap<>();
        prefixedToExpanded.put("nt:base", "{http://www.jcp.org/jcr/nt/1.0}base");
        prefixedToExpanded.put("foo: bar", "{http://www.example.com/foo} bar");
        prefixedToExpanded.put("quu:bar ", "{http://www.example.com/quu}bar ");

        for (String name : prefixedToExpanded.keySet()) {
            assertEquals(name, mapper.getOakNameOrNull(name));
            assertEquals(name, mapper.getOakName(name));
            assertEquals(name, mapper.getJcrName(name));
            assertEquals(prefixedToExpanded.get(name), mapper.getExpandedJcrName(name));
        }

        // unknown prefixes are only captured by the NameValidator
        String unknownPrefix = "unknown:bar";
        assertEquals(unknownPrefix, mapper.getOakNameOrNull(unknownPrefix));
        assertEquals(unknownPrefix, mapper.getOakName(unknownPrefix));
        assertEquals(unknownPrefix, mapper.getJcrName(unknownPrefix));
        try {
            mapper.getExpandedJcrName(unknownPrefix);
            fail("IllegalStateException expected");
        } catch (IllegalStateException e) {
            // successs
        }
    }

    @Test
    public void testIsExpandedName() {
        assertTrue(GlobalNameMapper.isExpandedName("{}something"));
        assertTrue(GlobalNameMapper.isExpandedName("{internal}something"));
        assertTrue(GlobalNameMapper.isExpandedName("{http://www.jcp.org/jcr/nt/1.0}something"));
        assertFalse(GlobalNameMapper.isExpandedName("{something not a namespace}something"));
        assertFalse(GlobalNameMapper.isExpandedName("rep:something"));
        assertFalse(GlobalNameMapper.isExpandedName("something"));
    }
}
