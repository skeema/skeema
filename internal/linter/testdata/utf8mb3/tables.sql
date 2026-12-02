# Table testing alias behavior of utf8mb3, which shows up as "utf8" in MariaDB
# below 10.6 and MySQL below 8.0.24 (and partially in MySQL 8.0.24-8.0.29).
# This test is run using just allow-charset=utf8mb3

CREATE TABLE badcscol (
	id int unsigned NOT NULL,
	fine varchar(20) COLLATE utf8mb4_swedish_ci, /* annotations:charset */
	name varchar(30),
	PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb3;

CREATE TABLE badcstable (
	id int unsigned NOT NULL,
	name varchar(30) COLLATE utf8mb3_unicode_ci,
	PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 /* annotations:charset */;
