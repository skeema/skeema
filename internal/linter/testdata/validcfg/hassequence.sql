# Note: Sequences are supported in MariaDB but not MySQL. When running tests on
# a non-MariaDB database server, the test runner injects --ignore-sequence=. to
# skip this statement entirely, which also causes its annotations comment to
# be ignored by the test runner as well.
CREATE SEQUENCE seq INCREMENT BY 2 /* annotations: has-sequence */;