import csv
import random
import shutil

from pathlib import Path
from datetime import datetime, timedelta

SEED = 42
DIRTY_RATE = 0.01

BASE_DIR = Path(__file__).resolve().parent.parent

RAW_DATA_DIR = BASE_DIR / "data" / "raw"
DIRTY_DATA_DIR = BASE_DIR / "data" / "dirty"

DIRTY_DATA_DIR.mkdir(
    parents=True,
    exist_ok=True,
)

random.seed(SEED)


def generate_dirty_tickets(tickets):

    dirty_tickets = [ticket.copy() for ticket in tickets]

    error_count = int(len(tickets) * DIRTY_RATE)

    selected = random.sample(
        dirty_tickets,
        error_count * 7,
    )

    groups = [selected[i * error_count : (i + 1) * error_count] for i in range(7)]

    # 1. Missing title
    for ticket in groups[0]:
        ticket["title"] = ""

    # 2. Inconsistent status capitalization
    for ticket in groups[1]:
        ticket["status"] = ticket["status"].upper()

    # 3. Unnecessary whitespace
    for ticket in groups[2]:
        ticket["priority"] = f" {ticket['priority']} "

    # 4. Invalid priority
    for ticket in groups[3]:
        ticket["priority"] = "critical"

    # 5. Invalid category reference
    for ticket in groups[4]:
        ticket["category_id"] = "999999"

    # 6. Invalid timestamp ordering
    for ticket in groups[5]:

        created_at = datetime.fromisoformat(ticket["created_at"])

        ticket["updated_at"] = (created_at - timedelta(hours=24)).isoformat()

    # 7. Duplicate records
    duplicates = [ticket.copy() for ticket in groups[6]]

    dirty_tickets.extend(duplicates)

    print(f"Missing titles: {error_count}")
    print(f"Inconsistent statuses: {error_count}")
    print(f"Whitespace issues: {error_count}")
    print(f"Invalid priorities: {error_count}")
    print(f"Invalid category references: {error_count}")
    print(f"Invalid timestamps: {error_count}")
    print(f"Duplicate records: {error_count}")

    return dirty_tickets


def generate_dirty_users(users):
    dirty_users = [user.copy() for user in users]

    duplicate_count = int(len(users) * DIRTY_RATE)

    selected_users = random.sample(users, duplicate_count)

    max_id = max(
        (int(user["id"]) for user in users),
        default=0,
    )

    for index, user in enumerate(selected_users, start=1):
        duplicate = user.copy()

        duplicate["id"] = str(max_id + index)
        duplicate["email"] = f" {user['email'].upper()} "

        dirty_users.append(duplicate)
    print(f"Business key duplicates: {duplicate_count}")
    return dirty_users


def main():
    print("Helpdesk Dirty Data Generator")
    # Copy all original datasets
    for file_path in sorted(RAW_DATA_DIR.glob("*.csv")):
        shutil.copy2(
            file_path,
            DIRTY_DATA_DIR / file_path.name,
        )
    # Read original tickets
    with (RAW_DATA_DIR / "tickets.csv").open("r", newline="", encoding="utf-8") as file:
        reader = csv.DictReader(file)
        fieldnames = reader.fieldnames
        tickets = list(reader)
    # Generate intentionally corrupted tickets
    dirty_tickets = generate_dirty_tickets(tickets)
    # Write dirty tickets
    with (DIRTY_DATA_DIR / "tickets.csv").open(
        "w", newline="", encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames,
        )
        writer.writeheader()
        writer.writerows(dirty_tickets)
    print(f"\nOriginal tickets: {len(tickets)}")
    print(f"Dirty dataset tickets: {len(dirty_tickets)}")
    print(f"Output directory: {DIRTY_DATA_DIR}")
    # Read original users
    with (RAW_DATA_DIR / "users.csv").open("r", newline="", encoding="utf-8") as file:
        reader = csv.DictReader(file)
        user_fieldnames = reader.fieldnames
        users = list(reader)
    dirty_users = generate_dirty_users(users)
    # Write dirty users
    with (DIRTY_DATA_DIR / "users.csv").open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=user_fieldnames,
        )
        writer.writeheader()
        writer.writerows(dirty_users)
    print(f"Original users: {len(users)}")
    print(f"Dirty dataset users: {len(dirty_users)}")


if __name__ == "__main__":
    main()
