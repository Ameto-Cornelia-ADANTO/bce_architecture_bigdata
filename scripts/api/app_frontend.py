from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from typing import List, Optional
from pymongo import MongoClient
import os

app = FastAPI(title="BCE")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ---------------------------------------------------------------------------
# Connexion MongoDB
# A ADAPTER : verifie le nom de ta base avec `docker exec mongodb_bce mongosh --eval "show dbs"`
# ---------------------------------------------------------------------------
MONGO_URI = os.environ.get("MONGO_URI", "mongodb://mongodb_bce:27017")
MONGO_DB = os.environ.get("MONGO_DB", "bce_db")
HDFS_WEBHDFS_URL = os.environ.get("HDFS_WEBHDFS_URL", "http://namenode:9870/webhdfs/v1")

client = MongoClient(MONGO_URI)
db = client[MONGO_DB]
enterprise_silver = db["enterprise_silver"]
hotel_gold = db["hotel_gold"]


@app.get("/")
def root():
    return {"message": "BCE Data Pipeline API", "version": "1.0"}


@app.get("/api/stats")
def get_stats():
    return {
        "total_enterprises": enterprise_silver.count_documents({}),
        "total_hotels_with_gold": hotel_gold.count_documents({}),
    }


@app.get("/api/enterprise/{enterprise_number}")
def get_enterprise_detail(enterprise_number: str):
    silver_doc = enterprise_silver.find_one({"enterprise_number": enterprise_number})
    if not silver_doc:
        raise HTTPException(status_code=404, detail="Entreprise non trouvee")

    gold_doc = hotel_gold.find_one({"enterprise_number": enterprise_number})
    years = (gold_doc or {}).get("years", [])

    # Activites NACE (peut etre vide si non scrapee)
    activities = [
        {
            "nace_code": a.get("NaceCode") or a.get("nace_code"),
            "label": a.get("NaceLabel") or a.get("nace_label") or a.get("label"),
        }
        for a in (silver_doc.get("activities") or [])
    ]

    # Adresse / contact (peut etre vide si non scrapee)
    addresses = silver_doc.get("addresses") or []
    address = addresses[0] if addresses else None

    return {
        "enterprise_number": silver_doc.get("enterprise_number"),
        "name": silver_doc.get("name"),
        "legal_form": silver_doc.get("legal_form"),
        "juridical_form_label": silver_doc.get("juridical_form_label"),
        "status": silver_doc.get("status_label") or silver_doc.get("status"),
        "sector": silver_doc.get("sector"),
        "start_date": silver_doc.get("start_date"),
        "address": address,  # None si pas encore scrapee
        "activities": activities,  # [] si pas encore scrapee
        "employee_count": silver_doc.get("employee_count"),  # None : pas dans le schema actuel
        "schema_type": (gold_doc or {}).get("schema_type"),
        "years": years,  # historique complet pour graphique + tableau ratios
    }



@app.get("/api/enterprise/{enterprise_number}/document/{year}/pdf")
def download_filing_pdf(enterprise_number: str, year: int):
    """Genere un PDF de synthese pour l'exercice demande (pas de vrai PDF NBB
    stocke - seul le CSV structure existe sur HDFS, donc on construit un
    rapport propre a partir des donnees deja calculees dans hotel_gold)."""
    from fastapi.responses import Response
    from fpdf import FPDF

    silver_doc = enterprise_silver.find_one({"enterprise_number": enterprise_number}) or {}
    gold_doc = hotel_gold.find_one({"enterprise_number": enterprise_number}) or {}
    year_data = next((y for y in gold_doc.get("years", []) if y["year"] == year), None)
    if not year_data:
        raise HTTPException(status_code=404, detail="Exercice non trouve")

    def euro(v):
        if v is None:
            return "-"
        return f"{v:,.2f} EUR".replace(",", " ")

    def pct(v):
        if v is None:
            return "-"
        return f"{v:.1f} %"

    address = (silver_doc.get("addresses") or [None])[0]
    address_line = ""
    if address:
        address_line = f"{address.get('street', '')} {address.get('number', '')}, {address.get('postal_code', '')} {address.get('city', '')}, {address.get('country', '')}"

    pdf = FPDF()
    pdf.add_page()
    pdf.set_font("Helvetica", "B", 16)
    pdf.cell(0, 10, silver_doc.get("name", enterprise_number), ln=True)
    pdf.set_font("Helvetica", "", 10)
    pdf.cell(0, 6, f"Numero BCE : {enterprise_number}", ln=True)
    pdf.cell(0, 6, f"Forme juridique : {silver_doc.get('juridical_form_label', '-')}", ln=True)
    pdf.cell(0, 6, f"Statut : {silver_doc.get('status_label') or silver_doc.get('status', '-')}", ln=True)
    if address_line:
        pdf.cell(0, 6, f"Adresse : {address_line}", ln=True)
    pdf.ln(4)

    pdf.set_font("Helvetica", "B", 13)
    pdf.cell(0, 8, f"Depot financier - Exercice {year}", ln=True)
    pdf.set_font("Helvetica", "", 9)
    pdf.cell(0, 5, f"Reference du depot : {year_data.get('filing_ref', '-')}", ln=True)
    pdf.ln(4)

    rows = [
        ("Chiffre d'affaires", euro(year_data.get("ca"))),
        ("Achats", euro(year_data.get("achats"))),
        ("Marge brute", euro(year_data.get("marge_brute"))),
        ("EBIT", euro(year_data.get("ebit"))),
        ("Resultat net", euro(year_data.get("resultat_net"))),
        ("Tresorerie", euro(year_data.get("tresorerie"))),
        ("Dettes financieres", euro(year_data.get("dettes_financieres"))),
        ("Fonds propres", euro(year_data.get("fonds_propres"))),
        ("Capital souscrit", euro(year_data.get("capital_souscrit"))),
    ]
    ratios = year_data.get("ratios") or {}
    rows += [
        ("Marge nette", pct(ratios.get("marge_nette_pct"))),
        ("ROE", pct(ratios.get("roe_pct"))),
        ("Taux d'endettement", pct(ratios.get("taux_endettement_pct"))),
    ]

    pdf.set_font("Helvetica", "B", 10)
    pdf.cell(90, 7, "Indicateur", border=1)
    pdf.cell(90, 7, "Valeur", border=1, ln=True)
    pdf.set_font("Helvetica", "", 10)
    for label, value in rows:
        pdf.cell(90, 7, label, border=1)
        pdf.cell(90, 7, value, border=1, ln=True)

    pdf.ln(6)
    pdf.set_font("Helvetica", "I", 8)
    pdf.multi_cell(0, 4, "Document genere a partir des donnees structurees deposees a la Banque Nationale de Belgique (BCE/NBB). Ce n'est pas le document officiel PDF depose par l'entreprise.")

    pdf_bytes = bytes(pdf.output())
    return Response(
        content=pdf_bytes,
        media_type="application/pdf",
        headers={"Content-Disposition": f'attachment; filename="{enterprise_number}_{year}.pdf"'},
    )


@app.get("/api/search")
def search_hotel(q: str = Query(..., min_length=1)):
    query = {
        "$or": [
            {"enterprise_number": {"$regex": q, "$options": "i"}},
            {"name": {"$regex": q, "$options": "i"}},
        ]
    }
    cursor = enterprise_silver.find(query).limit(25)

    results = []
    for doc in cursor:
        # status_label est parfois null dans la base -> fallback sur status brut
        status = doc.get("status_label") or doc.get("status")
        results.append({
            "enterprise_number": doc.get("enterprise_number"),
            "name": doc.get("name"),
            "status": status,
            "juridical_form_label": doc.get("juridical_form_label"),
        })

    return {"total": len(results), "results": results}