use product
ALTER TABLE posts ADD COLUMN status varchar(20) DEFAULT 'published';
INSERT INTO posts (user_id) VALUES (12345);
DROP TABLE comments;

use analytics
CREATE TABLE widget_counts (
  name varchar(40) NOT NULL,
  cnt int unsigned,
  PRIMARY KEY (name)
) ENGINE=InnoDB DEFAULT CHARSET=latin1 COLLATE=latin1_swedish_ci;
ALTER DATABASE analytics CHARACTER SET utf8mb3 COLLATE utf8mb3_swedish_ci;

CREATE DATABASE archives CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;
use archives
CREATE TABLE foo (
  id int unsigned NOT NULL AUTO_INCREMENT PRIMARY KEY
) ENGINE=InnoDB;

