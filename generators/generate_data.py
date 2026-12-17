import csv
import json
import argparse
import random
from pathlib import Path
from datetime import datetime, timedelta, timezone
from collections import defaultdict
from faker import Faker

DEPARTMENT_NAMES = [
    "IT",
    "Network",
    "Hardware",
    "Software",
    "Security",
    "Infrastructure",
    "Cloud",
    "Database",
    "Application Support",
    "Technical Operations",
]
ROLE_NAMES = [
    "admin",
    "agent",
]
DEPARTMENT_CATEGORIES = {
    "IT": [
        "Password Reset",
        "Account Access",
        "Email Issue",
        "User Configuration",
        "General IT Support",
    ],
    "Network": [
        "Network Outage",
        "VPN Issue",
        "Wi-Fi Connectivity",
        "DNS Issue",
        "Firewall Issue",
    ],
    "Hardware": [
        "Laptop Issue",
        "Monitor Issue",
        "Keyboard Issue",
        "Printer Issue",
        "Hardware Replacement",
    ],
    "Software": [
        "Software Installation",
        "Software Update",
        "License Issue",
        "Application Crash",
        "Compatibility Issue",
    ],
    "Security": [
        "Phishing Report",
        "Malware Detection",
        "Unauthorized Access",
        "Security Alert",
        "Access Violation",
    ],
    "Infrastructure": [
        "Server Outage",
        "Storage Issue",
        "Backup Failure",
        "Virtual Machine Issue",
        "Resource Exhaustion",
    ],
    "Cloud": [
        "Cloud Service Outage",
        "Cloud Access Issue",
        "Deployment Failure",
        "Cloud Storage Issue",
        "Cloud Configuration",
    ],
    "Database": [
        "Database Connection Issue",
        "Slow Query",
        "Database Outage",
        "Data Recovery",
        "Database Permission Issue",
    ],
    "Application Support": [
        "Login Issue",
        "Application Error",
        "Feature Not Working",
        "Integration Failure",
        "Performance Issue",
    ],
    "Technical Operations": [
        "Monitoring Alert",
        "Scheduled Maintenance",
        "Automation Failure",
        "Service Restart",
        "System Configuration",
    ],
}
REQUESTER_COMMENTS = [
    "The issue is still occurring.",
    "Please provide an update on this ticket.",
    "I have provided the requested information.",
    "The issue appears to be resolved.",
    "I am unable to complete my work.",
    "The problem started this morning.",
]

AGENT_COMMENTS = [
    "Investigating the reported issue.",
    "Reviewed the available system logs.",
    "Additional information is required.",
    "Applied the necessary configuration changes.",
    "Performed troubleshooting steps.",
    "Shared troubleshooting instructions with the requester.",
]

INTERNAL_COMMENTS = [
    "Further technical investigation is required.",
    "Discussed the issue with the support team.",
    "Reviewed internal diagnostic information.",
    "Escalation may be required.",
]

MAX_COMMENTS_PER_TICKET = 6
NUM_AGENTS = 100
NUM_ADMINS = 10
BASE_DATE = datetime(2023, 1, 1, tzinfo=timezone.utc)
USER_CREATION_END_DATE = datetime(2024, 1, 1, tzinfo=timezone.utc)
SEED = 42

NUM_DEPARTMENTS = 10
NUM_USERS = 1000
NUM_CATEGORIES = sum(len(names) for names in DEPARTMENT_CATEGORIES.values())
NUM_TICKETS = 5000
PRIORITIES = [
    "low",
    "medium",
    "high",
    "urgent",
]

PRIORITY_WEIGHTS = [
    25,
    45,
    25,
    5,
]

STATUSES = [
    "open",
    "under_review",
    "in_progress",
    "resolved",
    "closed",
]

STATUS_WEIGHTS = [
    15,
    10,
    15,
    35,
    25,
]

TICKET_START_DATE = datetime(2024, 1, 1, tzinfo=timezone.utc)

TICKET_END_DATE = datetime(2025, 1, 1, tzinfo=timezone.utc)


fake = Faker()


BASE_DIR = Path(__file__).resolve().parent.parent
RAW_DATA_DIR = BASE_DIR / "data" / "raw"

RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)


def generate_departments():
    departments = []

    for department_id, name in enumerate(DEPARTMENT_NAMES, start=1):
        department = {
            "id": department_id,
            "name": name,
            "created_at": BASE_DATE.isoformat(),
        }

        departments.append(department)

    return departments


def generate_roles():
    roles = []

    for role_id, name in enumerate(ROLE_NAMES, start=1):
        roles.append(
            {
                "id": role_id,
                "name": name,
            }
        )

    return roles


def generate_users(departments):
    users = []

    for user_id in range(1, NUM_USERS + 1):

        department = departments[(user_id - 1) % len(departments)]

        user = {
            "id": user_id,
            "email": (f"{fake.user_name()}.{user_id}" "@example.com"),
            "department_id": department["id"],
            "is_active": True,
            "created_at": random_datetime(
                BASE_DATE,
                USER_CREATION_END_DATE,
            ).isoformat(),
        }

        users.append(user)

    return users


def generate_user_roles(users, roles):
    user_roles = []

    role_ids = {role["name"]: role["id"] for role in roles}

    agent_ids = [user["id"] for user in users[:NUM_AGENTS]]

    admin_ids = random.sample(
        agent_ids,
        NUM_ADMINS,
    )

    for user_id in agent_ids:
        user_roles.append(
            {
                "user_id": user_id,
                "role_id": role_ids["agent"],
            }
        )

    for user_id in admin_ids:
        user_roles.append(
            {
                "user_id": user_id,
                "role_id": role_ids["admin"],
            }
        )

    return user_roles


def generate_categories(departments):
    categories = []
    category_id = 1

    for department in departments:

        category_names = DEPARTMENT_CATEGORIES[department["name"]]

        for name in category_names:

            category = {
                "id": category_id,
                "name": name,
                "department_id": department["id"],
                "is_active": True,
                "created_at": BASE_DATE.isoformat(),
            }

            categories.append(category)

            category_id += 1

    return categories


def get_agents_by_department(users, roles, user_roles):
    agent_role_id = next(role["id"] for role in roles if role["name"] == "agent")

    agent_ids = {
        user_role["user_id"]
        for user_role in user_roles
        if user_role["role_id"] == agent_role_id
    }

    agents_by_department = defaultdict(list)

    for user in users:
        if user["id"] in agent_ids and user["is_active"]:
            agents_by_department[user["department_id"]].append(user)

    return agents_by_department


def generate_tickets(
    users,
    categories,
    agents_by_department,
    num_tickets,
):
    tickets = []

    active_users = [user for user in users if user["is_active"]]

    active_categories = [category for category in categories if category["is_active"]]

    for ticket_id in range(1, num_tickets + 1):

        # Select requester and category
        requester = random.choice(active_users)
        category = random.choice(active_categories)

        department_id = category["department_id"]

        # Generate priority and status
        requested_priority = random.choices(
            PRIORITIES,
            weights=PRIORITY_WEIGHTS,
            k=1,
        )[0]

        status = random.choices(
            STATUSES,
            weights=STATUS_WEIGHTS,
            k=1,
        )[0]

        priority = requested_priority

        # Generate eligible agents
        eligible_agents = [
            agent
            for agent in agents_by_department[department_id]
            if agent["id"] != requester["id"]
        ]

        assigned_to = None

        if status != "open":
            if not eligible_agents:
                raise ValueError(
                    f"No eligible agents for " f"department {department_id}"
                )

            assigned_to = random.choice(eligible_agents)["id"]

        # Generate valid timestamps
        requester_created_at = datetime.fromisoformat(requester["created_at"])

        earliest_creation = max(
            TICKET_START_DATE,
            requester_created_at,
        )

        created_at = random_datetime(
            earliest_creation,
            TICKET_END_DATE - timedelta(days=14),
        )

        if status == "open":
            updated_at = created_at
        else:
            updated_at = created_at + timedelta(hours=random.randint(1, 336))

        # Create the ticket record
        ticket = {
            "id": ticket_id,
            "title": f"{category['name']} reported",
            "description": fake.sentence(nb_words=15)[:150],
            "category_id": category["id"],
            "department_id": department_id,
            "requester_id": requester["id"],
            "assigned_to": assigned_to,
            "requested_priority": requested_priority,
            "priority": priority,
            "status": status,
            "created_at": created_at.isoformat(),
            "updated_at": updated_at.isoformat(),
            "is_deleted": False,
            "deleted_at": None,
        }

        tickets.append(ticket)

    return tickets


def generate_ticket_comments(tickets):
    comments = []
    comment_id = 1

    for ticket in tickets:

        created_at = datetime.fromisoformat(ticket["created_at"])

        updated_at = datetime.fromisoformat(ticket["updated_at"])

        num_comments = random.randint(0, MAX_COMMENTS_PER_TICKET)

        possible_authors = [ticket["requester_id"]]

        if ticket["assigned_to"] is not None:
            possible_authors.append(ticket["assigned_to"])

        comment_times = sorted(
            random_datetime(created_at, updated_at) for _ in range(num_comments)
        )

        for comment_time in comment_times:

            author_id = random.choice(possible_authors)

            is_agent = author_id == ticket["assigned_to"]

            is_internal = is_agent and random.random() < 0.2

            if is_internal:
                message = random.choice(INTERNAL_COMMENTS)

            elif is_agent:
                message = random.choice(AGENT_COMMENTS)

            else:
                message = random.choice(REQUESTER_COMMENTS)

            comment = {
                "id": comment_id,
                "ticket_id": ticket["id"],
                "user_id": author_id,
                "message": message,
                "is_internal": is_internal,
                "created_at": comment_time.isoformat(),
            }

            comments.append(comment)

            comment_id += 1

    return comments


def generate_status_events(tickets):
    events = []
    event_id = 1

    for ticket in tickets:

        created_at = datetime.fromisoformat(ticket["created_at"])

        updated_at = datetime.fromisoformat(ticket["updated_at"])

        current_status = ticket["status"]

        final_index = STATUSES.index(current_status)

        status_history = STATUSES[: final_index + 1]

        total_seconds = int((updated_at - created_at).total_seconds())

        for index, new_status in enumerate(status_history):

            if index == 0:

                old_status = None
                changed_by = ticket["requester_id"]
                changed_at = created_at

            else:

                old_status = status_history[index - 1]

                changed_by = ticket["assigned_to"]

                elapsed_seconds = total_seconds * index // final_index

                changed_at = created_at + timedelta(seconds=elapsed_seconds)

            event = {
                "id": event_id,
                "ticket_id": ticket["id"],
                "old_status": old_status,
                "new_status": new_status,
                "changed_by": changed_by,
                "changed_at": changed_at.isoformat(),
            }

            events.append(event)

            event_id += 1

    return events


def write_csv(filename, fieldnames, records):
    file_path = RAW_DATA_DIR / filename

    with file_path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)

        writer.writeheader()
        writer.writerows(records)

    print(f"Generated {len(records)} records: {filename}")
def write_jsonl(filename, records):
    file_path = RAW_DATA_DIR / filename

    with file_path.open("w", encoding="utf-8") as file:
        for record in records:
            file.write(json.dumps(record, ensure_ascii=False) + "\n")

    print(f"Generated {len(records)} records: {filename}")

def random_datetime(start, end):
    total_seconds = int((end - start).total_seconds())

    random_seconds = random.randint(0, total_seconds)

    return start + timedelta(seconds=random_seconds)

def parse_args():
    parser = argparse.ArgumentParser(
        description="Generate synthetic Helpdesk datasets"
    )

    parser.add_argument(
        "--tickets",
        type=int,
        default=NUM_TICKETS,
        help="Number of tickets to generate",
    )

    parser.add_argument(
        "--seed",
        type=int,
        default=SEED,
        help="Random seed for reproducibility",
    )

    args = parser.parse_args()

    if args.tickets <= 0:
        parser.error("--tickets must be greater than zero")

    return args

def main():
    args = parse_args()

    random.seed(args.seed)
    fake.seed_instance(args.seed)
    print("Helpdesk Synthetic Data Generator")
    print("Random seed:", args.seed)
    print("Number of tickets:", args.tickets)
    print("Output directory:", RAW_DATA_DIR)

    departments = generate_departments()

    roles = generate_roles()

    users = generate_users(departments)

    user_roles = generate_user_roles(users, roles)
    categories = generate_categories(departments)
    agents_by_department = get_agents_by_department(
        users,
        roles,
        user_roles,
    )

    tickets = generate_tickets(
        users,
        categories,
        agents_by_department,
        args.tickets,
    )
    comments = generate_ticket_comments(tickets)

    status_events = generate_status_events(tickets)

    write_csv(
        "departments.csv",
        ["id", "name", "created_at"],
        departments,
    )

    write_csv(
        "roles.csv",
        ["id", "name"],
        roles,
    )

    write_csv(
        "users.csv",
        [
            "id",
            "email",
            "department_id",
            "is_active",
            "created_at",
        ],
        users,
    )

    write_csv(
        "user_roles.csv",
        ["user_id", "role_id"],
        user_roles,
    )
    write_csv(
        "categories.csv",
        [
            "id",
            "name",
            "department_id",
            "is_active",
            "created_at",
        ],
        categories,
    )
    write_csv(
        "tickets.csv",
        [
            "id",
            "title",
            "description",
            "category_id",
            "department_id",
            "requester_id",
            "assigned_to",
            "requested_priority",
            "priority",
            "status",
            "created_at",
            "updated_at",
            "is_deleted",
            "deleted_at",
        ],
        tickets,
    )
    write_jsonl("tickets.jsonl", tickets)
    write_csv(
        "ticket_comments.csv",
        [
            "id",
            "ticket_id",
            "user_id",
            "message",
            "is_internal",
            "created_at",
        ],
        comments,
    )

    write_csv(
        "ticket_status_events.csv",
        [
            "id",
            "ticket_id",
            "old_status",
            "new_status",
            "changed_by",
            "changed_at",
        ],
        status_events,
    )


if __name__ == "__main__":
    main()
