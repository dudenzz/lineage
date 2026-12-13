import os

# Connection settings. Defaults keep the original setup (local SQL Server Express on
# Windows, Windows authentication). For SQL Server in Docker / on Linux, set e.g.:
#   LINEAGE_DB_HOST=127.0.0.1,1433  LINEAGE_DB_USER=sa  LINEAGE_DB_PASSWORD=...
db_hostname = os.environ.get("LINEAGE_DB_HOST", "DESKTOP-AHFJQ66\\SQLEXPRESS")
db_user = os.environ.get("LINEAGE_DB_USER")          # None -> Windows (trusted) authentication
db_password = os.environ.get("LINEAGE_DB_PASSWORD")
db_database = os.environ.get("LINEAGE_DB_NAME", "Lineage")
db_directory = "databases"
db_service = "MSSQL$SQLEXPRESS"
# Place the .mdf/.ldf files in ./databases only for the original local Windows setup.
# With SQL authentication (e.g. a Docker server) the server's default data folder is used.
db_use_local_files = db_user is None and os.name == "nt"
db_creation_script_url = "https://raw.githubusercontent.com/microsoft/sql-server-samples/master/samples/databases/northwind-pubs/instnwnd.sql"

csv_train_directory = "csv/train"
csv_test_directory = "csv/test"
csv_nn_directory = "csv/training_files"

kg_base_knowledge_graph = 'ontology/put-dataset-data-lineage-individuals-base.rdf'

scenarios = 'src/SQL_scripts'
