# Tables using InnoDB transparent page compression with MariaDB syntax.

use testing;

# Keep in sync with integration.sql's actor_in_film
CREATE TABLE actor_in_film_comp (
	actor_id smallint(5) unsigned NOT NULL,
	film_name varchar(60) NOT NULL,
	PRIMARY KEY (actor_id,film_name),
	KEY film_name (film_name)
) ENGINE=InnoDB DEFAULT CHARSET=latin1 COLLATE=latin1_swedish_ci PAGE_COMPRESSED=1 PAGE_COMPRESSION_LEVEL=9;

# Variant of above with more table options; MariaDB puts engine-specific options
# after the COMMENT clause, whereas other options go before
CREATE TABLE many_opts_comp (
	actor_id smallint(5) unsigned NOT NULL,
	film_name varchar(60) NOT NULL,
	PRIMARY KEY (actor_id,film_name),
	KEY film_name (film_name)
) ENGINE=InnoDB DEFAULT CHARSET=latin1 COLLATE=latin1_swedish_ci PAGE_COMPRESSED=1 row_format=Dynamic PAGE_COMPRESSION_LEVEL=9 comment='hello world';
