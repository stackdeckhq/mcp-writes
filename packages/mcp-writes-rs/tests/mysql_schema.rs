#[test]
fn mysql_schema_matches_static_migration() {
    assert_eq!(
        stackdeck_mcp_writes::MYSQL_SCHEMA_SQL,
        include_str!("../../../migrations/mysql/0001_init.sql")
    );
}
