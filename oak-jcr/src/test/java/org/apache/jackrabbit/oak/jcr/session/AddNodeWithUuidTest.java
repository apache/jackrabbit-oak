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
package org.apache.jackrabbit.oak.jcr.session;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.UUID;

import javax.jcr.ItemExistsException;
import javax.jcr.Node;
import javax.jcr.RepositoryException;
import javax.jcr.Session;
import javax.jcr.nodetype.ConstraintViolationException;
import javax.jcr.nodetype.NodeDefinitionTemplate;
import javax.jcr.nodetype.NodeTypeManager;
import javax.jcr.nodetype.NodeTypeTemplate;

import org.apache.jackrabbit.oak.fixture.NodeStoreFixture;
import org.apache.jackrabbit.oak.jcr.AbstractRepositoryTest;
import org.junit.Before;
import org.junit.Test;

/**
 * Tests for {@link NodeImpl#addNodeWithUuid}
 */
public class AddNodeWithUuidTest extends AbstractRepositoryTest {

    public AddNodeWithUuidTest(NodeStoreFixture fixture) {
        super(fixture);
    }

    @Before
    public void registerNodeTypes() throws RepositoryException {
        Session session = getAdminSession();
        session.getWorkspace().getNamespaceRegistry().registerNamespace("test", "urn:test");
        NodeTypeManager manager = session.getWorkspace().getNodeTypeManager();
        
        NodeTypeTemplate type = manager.createNodeTypeTemplate();
        type.setName("test:referenceable");
        type.setDeclaredSuperTypeNames(new String[] {"nt:unstructured", "mix:referenceable"});
        manager.registerNodeType(type, false);

        NodeTypeTemplate parentType = manager.createNodeTypeTemplate();
        parentType.setName("test:parent");
        NodeDefinitionTemplate child = manager.createNodeDefinitionTemplate();
        child.setName("*");
        child.setRequiredPrimaryTypeNames(new String[] {"test:referenceable"});
        child.setDefaultPrimaryTypeName("test:referenceable");
        parentType.getNodeDefinitionTemplates().add(child);
        manager.registerNodeType(parentType, false);
        
        NodeTypeTemplate noDefaultType = manager.createNodeTypeTemplate();
        noDefaultType.setName("test:noDefault");
        child.setDefaultPrimaryTypeName(null);
        noDefaultType.getNodeDefinitionTemplates().add(child);
        manager.registerNodeType(noDefaultType, false);
    }

    @Test
    public void referenceablePrimaryTypes() throws Exception {
        String explicitUuid = UUID.randomUUID().toString();
        Node explicit = root().addNodeWithUuid("explicit", "test:referenceable", explicitUuid);
        NodeImpl<?> parent = (NodeImpl<?>) root().addNode("parent", "test:parent");
        
        String defaultUuid = UUID.randomUUID().toString();
        Node defaultNode = parent.addNodeWithUuid("child", defaultUuid);
        
        getAdminSession().save();
        getAdminSession().refresh(false);
        
        assertUuid(explicit, explicitUuid);
        assertUuid(defaultNode, defaultUuid);
    }

    @Test
    public void nonReferenceablePrimaryTypes() throws Exception {
        NodeImpl<?> root = root();
        String uuid = UUID.randomUUID().toString();
        assertThrows(ConstraintViolationException.class, () -> root.addNodeWithUuid("explicit", "nt:folder", uuid));
        assertThrows(ConstraintViolationException.class, () -> root.addNodeWithUuid("default", uuid));
        
        NodeImpl<?> parent = (NodeImpl<?>) root.addNode("parent", "test:noDefault");
        assertThrows(ConstraintViolationException.class, () -> parent.addNodeWithUuid("child", uuid));
        assertFalse(root.hasNode("explicit"));
        assertFalse(root.hasNode("default"));
        assertFalse(parent.hasNode("child"));
    }

    @Test
    public void nullUuid() throws Exception {
        Node plain = root().addNodeWithUuid("plain", null);
        assertFalse(plain.isNodeType("mix:referenceable"));
        assertFalse(plain.hasProperty("jcr:uuid"));
        
        Node referenceable = root().addNodeWithUuid("referenceable", "test:referenceable", null);
        
        getAdminSession().save();
        
        assertUuid(referenceable, referenceable.getIdentifier());
    }

    @Test
    public void uuidCollisions() throws Exception {
        NodeImpl<?> root = root();
        String uuid = UUID.randomUUID().toString();
        Node first = root.addNodeWithUuid("first", "test:referenceable", uuid);
        
        assertCollision(uuid);
        getAdminSession().save();
        assertCollision(uuid);
        assertFalse(getAdminSession().hasPendingChanges());
        
        first.remove();
        Node replacement = root.addNodeWithUuid("second", "test:referenceable", uuid);
        getAdminSession().save();
        assertUuid(replacement, uuid);
    }

    @Test
    public void rejectsUuidWithPathSuffix() throws Exception {
        Session session = getAdminSession();
        NodeImpl<?> root = root();
        String uuidWithPath = UUID.randomUUID() + "/child";
        assertFalse(session.hasPendingChanges());

        assertThrows(ConstraintViolationException.class, () -> root.addNodeWithUuid("invalidUuid", "test:referenceable", uuidWithPath));

        assertFalse(root.hasNode("invalidUuid"));
        assertFalse(session.hasPendingChanges());
    }

    private NodeImpl<?> root() throws RepositoryException {
        return (NodeImpl<?>) getAdminSession().getRootNode();
    }

    private void assertCollision(String uuid) throws RepositoryException {
        NodeImpl<?> root = root();
        assertThrows(ItemExistsException.class, () -> root.addNodeWithUuid("second", "test:referenceable", uuid));
        assertFalse(root.hasNode("second"));
        assertEquals("/first", getAdminSession().getNodeByIdentifier(uuid).getPath());
    }

    private void assertUuid(Node node, String uuid) throws RepositoryException {
        assertTrue(node.isNodeType("mix:referenceable"));
        assertEquals(0, node.getMixinNodeTypes().length);
        assertEquals(uuid, node.getIdentifier());
        assertEquals(uuid, node.getProperty("jcr:uuid").getString());
        assertEquals(node.getPath(), getAdminSession().getNodeByIdentifier(uuid).getPath());
    }
}
