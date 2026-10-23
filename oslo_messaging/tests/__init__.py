# Copyright 2014 eNovance
# All Rights Reserved.
#
#    Licensed under the Apache License, Version 2.0 (the "License"); you may
#    not use this file except in compliance with the License. You may obtain
#    a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
#    Unless required by applicable law or agreed to in writing, software
#    distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
#    WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
#    License for the specific language governing permissions and limitations
#    under the License.

import os

# Select before importing the tests: monkey patching is process-wide and
# cannot be undone when a fixture chooses a native-thread executor.
# This is meant for the functional suite: setting it also turns off
# monkey patching for the unit tests, some of which need Eventlet.
EXECUTOR = os.environ.get('OSLO_MESSAGING_TEST_EXECUTOR', 'eventlet')
if EXECUTOR not in ('eventlet', 'threading'):
    raise ValueError(
        'OSLO_MESSAGING_TEST_EXECUTOR must be eventlet or threading'
    )
if EXECUTOR == 'eventlet':
    import eventlet

    eventlet.monkey_patch()
