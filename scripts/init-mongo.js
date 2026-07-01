// ============================================
// INITIALISATION MONGODB - BCE BIG DATA 
// ============================================

db = db.getSiblingDB('bce_db');

// Créer la collection des entreprises
db.createCollection('enterprises');

// Index
db.enterprises.createIndex({ "enterprise_number": 1 }, { unique: true });
db.enterprises.createIndex({ "status": 1 });
db.enterprises.createIndex({ "name": 1 });

// Seed initial
print("🌱 Seed initial des entreprises...");
db.enterprises.insertMany([
  {
    enterprise_number: "0836157420",
    name: "Apple Retail Belgium",
    status: "Active",
    legal_form: "BVBA",
    sector: "Commerce",
    inserted_at: new Date(),
    updated_at: new Date()
  },
  {
    enterprise_number: "0878065378",
    name: "Google Belgium",
    status: "Active",
    legal_form: "BVBA",
    sector: "Tech",
    inserted_at: new Date(),
    updated_at: new Date()
  },
  {
    enterprise_number: "0203430576",
    name: "SNCB",
    status: "Active",
    legal_form: "NV",
    sector: "Transport",
    inserted_at: new Date(),
    updated_at: new Date()
  },
  {
    enterprise_number: "0477470187",
    name: "Proximus",
    status: "Active",
    legal_form: "NV",
    sector: "Telecom",
    inserted_at: new Date(),
    updated_at: new Date()
  },
  {
    enterprise_number: "0202206162",
    name: "Belfius Bank",
    status: "Active",
    legal_form: "NV",
    sector: "Finance",
    inserted_at: new Date(),
    updated_at: new Date()
  },
  {
    enterprise_number: "0403435176",
    name: "KBC Bank",
    status: "Active",
    legal_form: "NV",
    sector: "Finance",
    inserted_at: new Date(),
    updated_at: new Date()
  },
  {
    enterprise_number: "0475324804",
    name: "Colruyt Group",
    status: "Active",
    legal_form: "NV",
    sector: "Distribution",
    inserted_at: new Date(),
    updated_at: new Date()
  },
  {
    enterprise_number: "0403458646",
    name: "Delhaize",
    status: "Active",
    legal_form: "NV",
    sector: "Distribution",
    inserted_at: new Date(),
    updated_at: new Date()
  },
  {
    enterprise_number: "0403230605",
    name: "Solvay",
    status: "Active",
    legal_form: "NV",
    sector: "Chemicals",
    inserted_at: new Date(),
    updated_at: new Date()
  },
  {
    enterprise_number: "0404020147",
    name: "UCB",
    status: "Active",
    legal_form: "NV",
    sector: "Pharma",
    inserted_at: new Date(),
    updated_at: new Date()
  }
]);

print("✅ " + db.enterprises.countDocuments() + " entreprises initialisées");

// -------- State Database --------
db = db.getSiblingDB('state_db');
db.createCollection('downloads');

db.downloads.createIndex({ "enterprise_number": 1, "source": 1, "deposit_id": 1 }, { unique: true });
db.downloads.createIndex({ "enterprise_number": 1, "status": 1 });
db.downloads.createIndex({ "source": 1, "status": 1 });
db.downloads.createIndex({ "last_updated": -1 });

print("✅ State DB initialisée");
print("\n🎯 Initialisation terminée !");