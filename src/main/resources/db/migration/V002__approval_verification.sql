CREATE TABLE approval_verification(
 organization_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 document_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 revision INT NOT NULL,
 verification_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 schema_version INT NOT NULL,
 algorithm VARCHAR(12) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 digest CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 approved_document_version BIGINT NOT NULL,
 registered_at DATETIME(6) NOT NULL,
 PRIMARY KEY(organization_id,document_id,revision),UNIQUE(verification_id),
 FOREIGN KEY(organization_id,document_id,revision) REFERENCES submission(organization_id,document_id,revision),
 CHECK(schema_version>0 AND approved_document_version>0),CHECK(digest REGEXP '^[0-9a-f]{64}$')
);
