"""Made-up data: bank transfers with scams and sanctioned payees, and small test files."""
import math
import random
from datetime import datetime, timedelta

FIRST = ["Alice", "Omar", "Priya", "Tom", "Mei", "Carlos", "Fatima", "John", "Sofia", "Daniel",
         "Aisha", "Peter", "Nina", "Ravi", "Emma", "Lucas", "Hana", "George", "Maria", "Samir"]
LAST = ["Walker", "Khan", "Patel", "Brown", "Chen", "Garcia", "Okafor", "Smith", "Rossi", "Novak",
        "Ahmed", "Taylor", "Ivanova", "Sharma", "Wilson", "Silva", "Sato", "Evans", "Lopez", "Haddad"]


def person_name(rng):
    return f"{rng.choice(FIRST)} {rng.choice('ABCDEFGHJKLMNPRSTW')} {rng.choice(LAST)}"


def misspell(name, rng):
    """Change one letter, as a fraudster or a typing mistake might."""
    spots = [i for i, letter in enumerate(name) if letter.isalpha()]
    if len(name) < 12 or not spots:
        return name
    i = rng.choice(spots)
    return name[:i] + name[i + 1:]


def make_transfers(start_date, days, customers, per_day, sanctioned_names, planted, seed=11):
    """Return transfers in time order. is_scam and is_planted are the answers for checking."""
    rng = random.Random(seed)
    start = datetime.strptime(start_date, "%Y-%m-%d")
    names = {}
    people = []
    for number in range(customers):
        payees = [f"P{rng.randrange(customers * 3):06d}" for _ in range(rng.randint(2, 6))]
        people.append({"id": f"A{number:05d}", "typical": rng.uniform(20, 300), "payees": payees})

    rows = []

    def add(sender, payee, when, amount, is_scam, payee_name=None, is_planted=0):
        if payee not in names:
            names[payee] = payee_name or person_name(rng)
        rows.append({"txn_id": f"T{len(rows):08d}", "event_time": when.strftime("%Y-%m-%d %H:%M:%S"),
                     "sender_id": sender, "payee_id": payee, "payee_name": names[payee],
                     "amount": round(amount, 2), "currency": "GBP", "is_fraud": int(is_scam),
                     "is_planted": int(is_planted)})

    for day in range(days):
        midnight = start + timedelta(days=day)
        for _ in range(per_day):
            person = rng.choice(people)
            when = midnight + timedelta(hours=rng.randint(7, 22), seconds=rng.randrange(3600))
            amount = person["typical"] * math.exp(rng.gauss(0, 0.6))
            payee = rng.choice(person["payees"])
            if rng.random() < 0.05:                      # paying someone new is normal too
                payee = f"N{day:03d}{rng.randrange(100000):05d}"
                person["payees"].append(payee)
                if rng.random() < 0.15:                  # such as a car or a deposit
                    amount *= rng.uniform(4, 15)
            add(person["id"], payee, when, amount, False)

        # A scam: several people are tricked into paying one "mule" account
        mule = f"M{day:05d}"
        first_call = midnight + timedelta(hours=rng.randint(9, 16))
        for victim in rng.sample(people, min(len(people), rng.randint(3, 7))):
            when = first_call + timedelta(minutes=rng.randrange(1, 240))
            amount = victim["typical"] * rng.uniform(2, 20)
            add(victim["id"], mule, when, amount, True)

    # Payments to names taken from the sanctions list, to check that screening finds them
    chosen = rng.sample(sanctioned_names, min(planted, len(sanctioned_names)))
    for number, name in enumerate(chosen):
        when = start + timedelta(days=rng.randrange(days), hours=rng.randint(8, 20))
        written = misspell(name, rng) if number % 3 == 0 else name
        add(rng.choice(people)["id"], f"S{number:05d}", when, rng.uniform(100, 2000),
            False, payee_name=written, is_planted=1)

    return sorted(rows, key=lambda row: (row["event_time"], row["txn_id"]))


def make_sample_files(folder, seed=3):
    """Small fake copies of the three downloads, used by tests and --sample runs."""
    rng = random.Random(seed)
    folder.mkdir(parents=True, exist_ok=True)

    columns = ["Time"] + [f"V{i}" for i in range(1, 29)] + ["Amount", "Class"]
    lines = [",".join(columns)]
    for number in range(6000):
        fraud = int(rng.random() < 0.02)
        values = [rng.gauss(0, 1) for _ in range(28)]
        if fraud:
            values[0] -= 3
            values[13] -= 4
        amount = round(rng.uniform(1, 900 if fraud else 200), 2)
        lines.append(",".join(map(str, [number * 20] + [round(v, 4) for v in values] + [amount, fraud])))
    lines += lines[1:11]                                # a few repeated rows, like the real file
    (folder / "creditcard.csv").write_text("\n".join(lines) + "\n")

    fx = ["CURRENCY,TIME_PERIOD,OBS_VALUE"]
    for start in ["2013-08-20", "2017-11-20", "2025-12-20"]:
        day = datetime.strptime(start, "%Y-%m-%d")
        for offset in range(60):
            date = (day + timedelta(days=offset)).strftime("%Y-%m-%d")
            fx += [f"GBP,{date},0.85", f"USD,{date},1.20"]
    (folder / "ecb_rates.csv").write_text("\n".join(fx) + "\n")

    # Same column names as the IEEE-CIS files
    ieee = folder / "ieee"
    ieee.mkdir(exist_ok=True)
    pay = ["TransactionID,isFraud,TransactionDT,TransactionAmt,ProductCD,card1,card4,card6,P_emaildomain,C1,C13,C14,D1,D15"]
    who = ["TransactionID,DeviceType"]
    for number in range(4000):
        fraud = int(rng.random() < 0.05)
        pay.append(",".join(map(str, [
            3000000 + number, fraud, 86400 + number * 600, round(rng.uniform(5, 800 if fraud else 200), 2),
            rng.choice("WHCSR"), rng.randint(1000, 1200), "visa", rng.choice(["debit", "credit"]),
            rng.choice(["gmail.com", "company.example", ""]), rng.randint(5, 30) if fraud else rng.randint(0, 6),
            rng.randint(0, 20), rng.randint(0, 5), rng.randint(0, 300), rng.randint(0, 300)])))
        if number % 4 == 0:
            who.append(f"{3000000 + number},{rng.choice(['desktop', 'mobile'])}")
    (ieee / "train_transaction.csv").write_text("\n".join(pay) + "\n")
    (ieee / "train_identity.csv").write_text("\n".join(who) + "\n")

    sdn = []
    for number in range(200):
        surname = "".join(rng.choice("BDKMNRSTVZ") + rng.choice("AEIOU") for _ in range(4))
        given = "".join(rng.choice("BDKMNRSTVZ") + rng.choice("AEIOU") for _ in range(3))
        sdn.append(f'{number},"{surname}, {given}","individual","TEST",-0- ,-0- ,-0- ,-0- ,-0- ,-0- ,-0- ,-0- ')
    (folder / "sdn.csv").write_text("\n".join(sdn) + "\n")
