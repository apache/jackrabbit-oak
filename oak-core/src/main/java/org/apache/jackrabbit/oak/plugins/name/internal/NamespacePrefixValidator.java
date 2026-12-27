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
package org.apache.jackrabbit.oak.plugins.name.internal;

import org.apache.jackrabbit.oak.plugins.name.Namespaces;
import org.apache.jackrabbit.oak.spi.namespace.NamespaceConstants;
import org.jetbrains.annotations.NotNull;

/**
 * Prefix syntax shared by namespace registration and name mapping.
 */
public final class NamespacePrefixValidator {

    private NamespacePrefixValidator() {
    }

    /**
     * Checks whether a prefix can qualify a name in a non-default namespace.
     *
     * @param prefix the prefix to check
     * @return whether the prefix is usable
     */
    public static boolean isValidNonDefaultPrefix(@NotNull String prefix) {
        return Namespaces.isValidPrefix(prefix)
                && Namespaces.isValidLocalName(prefix)
                && !prefix.startsWith("{}")
                && !prefix.startsWith("{" + NamespaceConstants.NAMESPACE_REP + "}");
    }
}
