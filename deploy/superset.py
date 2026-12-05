import os
from urllib.parse import quote

password = quote(os.environ["SERVING_DB_PASSWORD"], safe="")
SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = f"postgresql+psycopg2://serving:{password}@serving:5432/serving"
