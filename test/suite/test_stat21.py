#!/usr/bin/env python
#
# Public Domain 2014-present MongoDB, Inc.
# Public Domain 2008-2014 WiredTiger, Inc.
#
# This is free and unencumbered software released into the public domain.
#
# Anyone is free to copy, modify, publish, use, compile, sell, or
# distribute this software, either in source code form or as a compiled
# binary, for any purpose, commercial or non-commercial, and by any
# means.
#
# In jurisdictions that recognize copyright laws, the author or authors
# of this software dedicate any and all copyright interest in the
# software to the public domain. We make this dedication for the benefit
# of the public at large and to the detriment of our heirs and
# successors. We intend this dedication to be an overt act of
# relinquishment in perpetuity of all present and future rights to this
# software under copyright law.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND,
# EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF
# MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT.
# IN NO EVENT SHALL THE AUTHORS BE LIABLE FOR ANY CLAIM, DAMAGES OR
# OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE,
# ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR
# OTHER DEALINGS IN THE SOFTWARE.

import wiredtiger, wttest
from wiredtiger import stat

# Session statistics for pages found in cache and pages read into cache.

class test_stat21(wttest.WiredTigerTestCase):
    conn_config = 'statistics=(fast)'
    uri = 'table:test_stat21'
    nrows = 10000

    def session_stats(self, session):
        c = session.open_cursor('statistics:session')
        values = (c[stat.session.page_cache_hit][2], c[stat.session.page_read][2])
        c.close()
        return values

    def read_all(self, session):
        c = session.open_cursor(self.uri)
        self.assertEqual(sum(1 for _ in c), self.nrows)
        c.close()

    def test_page_counters(self):
        self.session.create(self.uri, 'key_format=i,value_format=S')
        c = self.session.open_cursor(self.uri)
        for i in range(self.nrows):
            c[i] = 'v' * 100
        c.close()

        # Start with an empty cache.
        self.reopen_conn()
        self.read_all(self.session)
        hits, reads = self.session_stats(self.session)
        self.assertGreater(reads, 0)

        # The pages are in cache now: a second scan finds them there.
        self.read_all(self.session)
        hits2, reads2 = self.session_stats(self.session)
        self.assertGreater(hits2, hits)

        # The work of another session does not count here.
        other = self.conn.open_session()
        self.assertEqual(self.session_stats(other)[1], 0)
        self.read_all(other)
        self.assertGreater(self.session_stats(other)[0], 0)
        self.assertEqual(self.session_stats(self.session), (hits2, reads2))
