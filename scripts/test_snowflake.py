from src.storage.snowflake_client import get_connection


def main():
    with get_connection() as connection, connection.cursor() as cursor:
        cursor.execute("""
                SELECT CURRENT_ACCOUNT(),
                       CURRENT_USER(),
                       CURRENT_ROLE(),
                       CURRENT_WAREHOUSE(),
                       CURRENT_DATABASE(),
                       CURRENT_SCHEMA()
            """)

        result = cursor.fetchone()
        labels = (
            "Account",
            "User",
            "Role",
            "Warehouse",
            "Database",
            "Schema",
        )

        for label, value in zip(labels, result, strict=True):
            print(f"{label}: {value}")

        print("Snowflake connection successful")


if __name__ == "__main__":
    main()
