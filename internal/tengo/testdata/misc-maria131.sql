# These tables cover MariaDB 13.1's new features which can impact introspection:
# INTERVAL partitioning, AHI table option, AHI index options

use testing;

# Automatic partition creation with INTERVAL syntax. Note that RANGE COLUMNS
# on date or datetime fails entirely on MariaDB 13.0 (only) due to a server
# bug, so this can't just use a 13.1 version-gate comment around the INTERVAL
# clause to be moved into a non-flavor-specific file like partition.sql!
CREATE TABLE prangecolinterval (
    id int unsigned NOT NULL AUTO_INCREMENT,
    created_on date NOT NULL,
    notes text,
    PRIMARY KEY (id, created_on)
) PARTITION BY RANGE COLUMNS(created_on) INTERVAL 1 DAY (
    PARTITION p0 VALUES LESS THAN ('2026-12-01')
);

CREATE TABLE ahi_tbl (
    actor_id smallint(5) unsigned NOT NULL AUTO_INCREMENT,
    first_name varchar(45) NOT NULL,
    last_name varchar(45) DEFAULT NULL,
    last_update timestamp(2) NOT NULL DEFAULT CURRENT_TIMESTAMP(2) ON UPDATE CURRENT_TIMESTAMP(2),
    ssn char(10) NOT NULL,
    PRIMARY KEY (actor_id),
    UNIQUE KEY idx_ssn (ssn),
    KEY idx_actor_name (last_name(10),first_name(1))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 STATS_PERSISTENT=0 ADAPTIVE_HASH_INDEX=NO COMMENT='hello world';

CREATE TABLE ahi_tbl_idx (
    actor_id smallint(5) unsigned NOT NULL AUTO_INCREMENT,
    first_name varchar(45) NOT NULL,
    last_name varchar(45) DEFAULT NULL,
    last_update timestamp(2) NOT NULL DEFAULT CURRENT_TIMESTAMP(2) ON UPDATE CURRENT_TIMESTAMP(2),
    ssn char(10) NOT NULL,
    PRIMARY KEY (actor_id),
    UNIQUE KEY idx_ssn (ssn),
    KEY idx_actor_name (last_name(10),first_name(1)) ADAPTIVE_HASH_INDEX=YES COMPLETE_FIELDS=1
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 ADAPTIVE_HASH_INDEX=NO  PAGE_COMPRESSED=1 PAGE_COMPRESSION_LEVEL=9 COMMENT='hello world';
