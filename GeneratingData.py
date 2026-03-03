from pyspark.sql import SparkSession
from pyspark.sql.functions import rand, expr, col, floor, when, lit
from pyspark.sql.types import StringType, DoubleType
import random

spark = SparkSession.builder.appName("SpendingAnalytics").getOrCreate()

user_count = 200000
transaction_count = 2000000

category_info = {
    "groceries": (
        ["Tesco", "Asda", "Sainsburys", "Morrisons", "Waitrose", "Lidl", "Aldi", "Iceland", "Ocado", "Co-op",
         "Poundland", "Marks and Spencer Food", "Farmfoods", "Heron Foods", "Spar", "Nisa", "Costco", "Booths",
         "Bestway", "Booker", "One Stop"], (15, 250)),
    "restaurants": (
        ["Greggs", "Starbucks", "Cafe Nero", "Costa", "Deliveroo", "Just Eat", "Pizza Hut", "Dominos", "McDonalds",
         "Wingstop", "KFC", "German Doner Kebab", "Burger King", "Tim Hortons", "Krispy Kreme", "Nandos",
         "Wagamama", "Subway", "Five Guys", "Taco Bell", "Papa Johns", "Franco Manca", "Prezzo", "Zizzi",
         "Bella Italia", "Itsu"], (10, 80)),
    "clothing": (
        ["H&M", "Uniqlo", "Primark", "M&S", "River Island", "JD Sports", "Sports Direct", "Foot Locker",
         "Deichmann", "Hollister", "Superdry", "Zara", "Topshop", "New Look", "Next", "TKMaxx", "Pull and Bear",
         "Bershka", "COS", "Arket", "Urban Outfitters", "Mango", "AllSaints", "Gymshark", "Abercrombie"], (50, 500)),
    "electronics": (
        ["Apple", "Samsung", "Amazon", "Currys", "John Lewis", "Argos", "Dell", "HP", "Lenovo", "Microsoft Store",
         "Ebuyer", "Scan", "Very", "AO", "Richer Sounds", "Game", "CeX"], (100, 2000)),
    "health": (
        ["Boots", "Superdrug", "Holland and Barrett", "Chemist Direct", "Lloyds Pharmacy", "Rowlands Pharmacy", "Vision Express", "Specsavers",
         "Lookfantastic", "The Body Shop", "Savers", "Well Pharmacy", "Pharmacy2U", "Harley Medical Group"], (5, 100)),
    "entertainment": (
        ["Netflix", "Odeon", "Vue", "Cineworld", "Spotify", "Disney Plus", "Amazon Prime Video", "Apple TV", "YouTube",
         "Paramount Plus", "Now TV", "Sky Cinema", "BBC iPlayer", "ITVX", "PlayStation Network", "Xbox Live", "Twitch",
         "Audible", "Crunchyroll"], (10, 50)),
    "banking": (
        ["Natwest", "HSBC", "TSB", "Lloyds Bank", "Barclays", "Santander", "Monzo", "Revolut", "Halifax", "Nationwide",
         "Metro Bank", "Starling Bank", "Virgin Money", "First Direct", "Chase", "Atom Bank",
         "Coventry Building Society"], (50, 10000)),
    "transport": (
        ["Uber", "Freenow", "Bolt", "Stagecoach", "Trainline", "National Express", "Heathrow Express", "Bee Network",
         "Arriva", "First Bus", "Greater Anglia", "Southern Rail", "Thameslink", "CrossCountry", "ScotRail",
         "Transport for London", "Megabus", "Enterprise Rent-A-Car"], (1, 50)),
    "home": (
        ["John Lewis", "Selfridges", "Amazon", "B and Q", "IKEA", "Screwfix", "Homebase", "Wayfair", "Dunelm", "DFS",
         "Habitat", "Argos Home", "The Range", "Robert Dyas", "Oak Furnitureland", "Homesense"], (10, 1000)),
    "subscriptions": (
        ["Netflix", "Spotify", "Amazon Prime", "Disney Plus", "Apple Music", "Audible", "YouTube Premium",
         "Paramount Plus", "Now TV", "Xbox Game Pass", "PlayStation Plus", "Adobe Creative Cloud", "Microsoft 365",
         "Headspace", "Calm", "Strava", "Notion", "Duolingo"], (5, 20)),
    "coffee_snacks": (
        ["Starbucks", "Cafe Nero", "Costa", "Tim Hortons", "Krispy Kreme", "Pret A Manger", "Greggs",
         "Black Sheep Coffee", "Gail's Bakery", "Caffe Ritazza", "AMT Coffee", "Blank Street Coffee", "Paul",
         "Muffin Break", "Coffee Republic", "Kaspa's"], (2, 15)),
    "gifts": (
        ["John Lewis", "Selfridges", "Amazon", "Etsy", "Thorntons", "Card Factory", "Moonpig", "Not On The High Street",
         "Clintons", "Hotel Chocolat", "Funky Pigeon", "Smyths Toys", "Hamleys", "The Entertainer",
         "MenKind", "Prezzybox"], (5, 500)),
    "sports": (
        ["Sports Direct", "JD Sports", "Decathlon", "Nike", "Adidas", "Puma", "Under Armour", "Reebok", "New Balance",
         "Go Outdoors", "Millets", "Mountain Warehouse", "Sweaty Betty", "Lululemon", "Evans Cycles",
         "Halfords"], (10, 300)),
    "education": (
        ["Amazon", "Waterstones", "Udemy", "Coursera", "Blackwells", "FutureLearn", "Skillshare", "Pluralsight", "edX",
         "Brilliant", "Udacity", "Khan Academy", "Open University", "Pearson", "WHSmith"], (10, 200)),
    "pets": (
        ["Pets at Home", "Pet Planet", "VetUK", "Zooplus", "Animed Direct", "Vets4Pets",
         "Jollyes", "Pet Drugs Online", "PetShop.co.uk", "Monster Pet Supplies", "Fetch"], (5, 200)),
    "insurance": (
        ["Aviva", "Direct Line", "AXA", "Zurich", "Admiral", "LV", "Churchill", "Hastings Direct", "More Than", "Saga",
         "Esure", "Sheilas Wheels", "AA Insurance", "RAC Insurance", "Policy Expert"], (50, 2000)),
    "miscellaneous": (
        ["Amazon", "Etsy", "eBay", "Gumtree", "Charity Shops", "Facebook Marketplace", "Vinted", "Depop",
         "OnBuy", "Shpock", "StockX"], (1, 500)),
    "utilities": (
        ["British Gas", "EDF Energy", "Thames Water", "Sky", "Virgin Media", "Octopus Energy", "Scottish Power", "E.ON",
         "OVO Energy", "TalkTalk", "BT", "Plusnet", "Utility Warehouse", "Severn Trent", "Anglian Water"], (30, 400)),
    "travel": (
        ["Expedia", "Booking.com", "Trainline", "Airbnb", "British Airways", "EasyJet", "Ryanair", "TUI", "Jet2",
         "Lastminute.com", "Skyscanner", "Trivago", "Agoda", "Emirates", "Qatar Airways", "Eurostar"], (50, 2000)),
    "mobile": (
        ["EE", "O2", "Vodafone", "Three", "Sky Mobile", "giffgaff", "Lebara", "Lycamobile", "VOXI", "Smarty",
         "iD Mobile", "Talkmobile", "Tesco Mobile", "Virgin Mobile", "BT Mobile", "Asda Mobile"], (10, 100)),
}

categories = list(category_info.keys())
payment_methods = ["credit", "debit", "apple_pay", "google_pay", "paypal", "klarna", "bank_transfer", "cash", "revolut", "monzo"]
device_types = ["mobile", "desktop", "tablet"]
transaction_status = ["completed", "pending", "failed", "refunded", "disputed"]
locations = [
    "London", "Manchester", "Birmingham", "Glasgow", "Leeds", "Liverpool", "Bristol", "Edinburgh",
    "Sheffield", "Leicester", "Coventry", "Bradford", "Cardiff", "Belfast", "Nottingham", "Kingston upon Hull",
    "Stoke on Trent", "Wolverhampton", "Derby", "Swansea", "Southampton", "Portsmouth", "Newcastle upon Tyne",
    "Brighton", "Plymouth", "Reading", "Aberdeen", "Luton", "Oxford", "Cambridge", "Milton Keynes",
    "Norwich", "Exeter", "Lancaster", "York", "Bath", "Gloucester", "Peterborough", "Worcester",
    "Chester", "Durham", "Blackpool", "Salford", "Preston", "Sunderland", "Inverness", "Bournemouth",
    "Middlesbrough", "Dundee", "Carlisle", "Ipswich",
]


def convert_expression(values):
    joined = ", ".join(f"'{v}'" for v in values)
    return f"array({joined})[cast(rand()*{len(values)} as int)]"


def pick_merchant(category):
    if category is None or random.random() < 0.04:
        return None
    merchants, _ = category_info.get(category, (["Amazon"], (10, 100)))
    return random.choice(merchants)


# making the amounts more realistic, leaning towards smaller transactions
def pick_amount(category):
    if category is None or random.random() < 0.03:
        return None
    _, (min_amount, max_amount) = category_info.get(category, (["Amazon"], (10, 100)))
    return round(random.betavariate(1.5, 5) * (max_amount - min_amount) + min_amount, 2)


def pick_new_balance():
    if random.random() < 0.03:
        return None
    if random.random() < 0.05:
        return round(random.uniform(-300, 0), 2)
    elif random.random() < 0.70:
        return round(random.uniform(50, 5000), 2)
    elif random.random() < 0.95:
        return round(random.uniform(5000, 20000), 2)
    else:
        return round(random.uniform(20000, 100000), 2)


merchant_udf = spark.udf.register("pick_merchant", pick_merchant, StringType())
amount_udf = spark.udf.register("pick_amount", pick_amount, DoubleType())
new_balance_udf = spark.udf.register("pick_new_balance", pick_new_balance, DoubleType())

data = spark.range(0, transaction_count).withColumnRenamed("id", "transaction_id")

data = (
    data
    .withColumn(
        "user_id",
        when(rand() < 0.01, None).otherwise(floor(rand() * user_count))
    )
    .withColumn(
        "transaction_date",
        when(rand() < 0.01, None)
        .otherwise(
            expr("date_sub(current_date(), cast(floor(rand() * 365) as int))")
        )
    )
    .withColumn(
        "category",
        expr(convert_expression(categories))
    )
    .withColumn(
        "merchant",
        merchant_udf(col("category"))
    )
    .withColumn(
        "amount",
        amount_udf(col("category"))
    )
    .withColumn(
        "payment_method",
        when(rand() < 0.03, None)
        .otherwise(expr(convert_expression(payment_methods)))
    )
    .withColumn(
        "new_balance",
        new_balance_udf()
    )
    .withColumn(
        "location",
        when(rand() < 0.04, None)
        .otherwise(expr(convert_expression(locations)))
    )
    .withColumn(
        "recurring",
        when(rand() < 0.03, None)
        .otherwise(
            when(col("category").isin("subscriptions", "utilities", "banking", "mobile"), True)
            .otherwise(rand() < 0.1)
        )
    )
    .withColumn(
        "currency",
        lit("GBP")
    )
    .withColumn(
        "transaction_status",
        when(rand() < 0.01, None)
        .otherwise(
            when(rand() < 0.75, lit("completed"))
            .when(rand() < 0.90, lit("pending"))
            .when(rand() < 0.94, lit("failed"))
            .when(rand() < 0.98, lit("refunded"))
            .otherwise(lit("disputed"))
        )
    )
    .withColumn(
        "device_type",
        when(rand() < 0.03, None)
        .otherwise(
            when(rand() < 0.60, lit("mobile"))
            .when(rand() < 0.90, lit("desktop"))
            .otherwise(lit("tablet"))
        )
    )
    .withColumn(
        "is_flagged",
        when(rand() < 0.005, True).otherwise(False)
    )
)

data.show(5)
data.coalesce(1).write.mode("overwrite").option("header", True).csv("transactions.csv")
