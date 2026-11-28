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

package org.apache.jackrabbit.oak.run;

import org.apache.jackrabbit.oak.run.commons.Command;

class UpgradeCommand implements Command {

    @Override
    public void execute(String... args) throws Exception {
        System.out.println("For Oak-to-Oak sidegrade, use the current oak-upgrade.");
        System.out.println("For Jackrabbit Classic migration, download oak-upgrade from Oak 2.8.0: "
                + "https://repo.maven.apache.org/maven2/org/apache/jackrabbit/oak-upgrade/2.8.0/oak-upgrade-2.8.0.jar");
    }

}
