import json
import os

from superset.app import create_app

TEN_KET_NOI = "Trino - Iceberg"

app = create_app()

with app.app_context():
    from superset import db
    from superset.models.core import Database

    da_co = db.session.query(Database).filter_by(database_name=TEN_KET_NOI).first()

    if da_co:
        print(f"Ket noi '{TEN_KET_NOI}' da ton tai, bo qua")
    else:
        with open("/trino-ca/ca.crt", encoding="utf-8") as f:
            chung_chi_ca = f.read()

        dang_nhap = {
            "auth_method": "basic",
            "auth_params": {
                "username": "superset_service",
                "password": os.environ["TRINO_SUPERSET_PASSWORD"],
            },
        }

        ket_noi = Database(
            database_name=TEN_KET_NOI,
            sqlalchemy_uri="trino://superset_service@trino:8443/iceberg",
            expose_in_sqllab=True,
            server_cert=chung_chi_ca,
            encrypted_extra=json.dumps(dang_nhap),
            extra=json.dumps({"allows_virtual_table_explore": True}),
        )
        db.session.add(ket_noi)
        db.session.commit()
        print(f"Da tao ket noi '{TEN_KET_NOI}'")
