-- op: select_polymorphic_concrete
-- dialect: mysql
SELECT `cti_contents`.* FROM (SELECT `cti_articles`.`id` AS `id`, `cti_articles`.`title` AS `title`, `cti_articles`.`body` AS `body`, CAST(NULL AS SIGNED) AS `duration`, ? AS `__type` FROM `cti_articles` UNION ALL SELECT `cti_videos`.`id` AS `id`, `cti_videos`.`title` AS `title`, CAST(NULL AS CHAR) AS `body`, `cti_videos`.`duration` AS `duration`, ? AS `__type` FROM `cti_videos`) AS `cti_contents` WHERE `title` LIKE ? ORDER BY `id` ASC LIMIT 25
-- params: [Text("cti_articles"), Text("cti_videos"), Text("R%")]
