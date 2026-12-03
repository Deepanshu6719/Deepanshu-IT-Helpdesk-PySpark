import csv
from pathlib import Path
from collections import defaultdict, Counter
from datetime import datetime


BASE_DIR = Path(__file__).resolve().parent.parent
RAW_DATA_DIR = BASE_DIR / "data" / "raw"


def read_csv(filename):
    file_path = RAW_DATA_DIR / filename

    with file_path.open(
        "r", newline="", encoding="utf-8"
    ) as file:
        return list(csv.DictReader(file))


def check(condition, message):
    if not condition:
        raise ValueError(message)

def validate_primary_keys(records, name):
    ids = [record["id"] for record in records]

    check(
        all(ids),
        f"{name}: Missing primary key",
    )

    check(
        len(ids) == len(set(ids)),
        f"{name}: Duplicate primary keys",
    )

    print(
        f"PASS: {name} primary keys"
    )

def validate_references(
    departments,
    roles,
    users,
    user_roles,
    categories,
):
    department_ids = {
        row["id"] for row in departments
    }

    user_ids = {
        row["id"] for row in users
    }

    role_ids = {
        row["id"] for row in roles
    }

    for user in users:
        check(
            user["department_id"] in department_ids,
            f"Invalid department for user {user['id']}",
        )

    for category in categories:
        check(
            category["department_id"] in department_ids,
            f"Invalid department for category "
            f"{category['id']}",
        )

    role_pairs = set()

    for row in user_roles:

        check(
            row["user_id"] in user_ids,
            "Invalid user-role user reference",
        )

        check(
            row["role_id"] in role_ids,
            "Invalid user-role role reference",
        )

        pair = (
            row["user_id"],
            row["role_id"],
        )

        check(
            pair not in role_pairs,
            f"Duplicate user-role relationship: {pair}",
        )

        role_pairs.add(pair)

    emails = [user["email"] for user in users]

    check(
        all(emails),
        "Missing user email",
    )

    check(
        len(emails) == len(set(emails)),
        "Duplicate user emails",
    )

    category_pairs = [
        (row["department_id"], row["name"])
        for row in categories
    ]

    check(
        len(category_pairs) == len(set(category_pairs)),
        "Duplicate category within department",
    )

    print("PASS: Reference datasets")


def validate_tickets(
    tickets,
    users,
    categories,
    roles,
    user_roles,
):
    users_by_id = {
        row["id"]: row for row in users
    }

    categories_by_id = {
        row["id"]: row for row in categories
    }

    agent_role_id = next(
        row["id"]
        for row in roles
        if row["name"] == "agent"
    )

    agent_ids = {
        row["user_id"]
        for row in user_roles
        if row["role_id"] == agent_role_id
    }

    valid_priorities = {
        "low", "medium", "high", "urgent"
    }

    valid_statuses = {
        "open",
        "under_review",
        "in_progress",
        "resolved",
        "closed",
    }

    for ticket in tickets:

        ticket_id = ticket["id"]

        check(
            ticket["requester_id"] in users_by_id,
            f"Ticket {ticket_id}: Invalid requester",
        )

        check(
            ticket["category_id"] in categories_by_id,
            f"Ticket {ticket_id}: Invalid category",
        )

        category = categories_by_id[
            ticket["category_id"]
        ]

        requester = users_by_id[
            ticket["requester_id"]
        ]

        check(
            category["department_id"]
            == ticket["department_id"],
            f"Ticket {ticket_id}: Department mismatch",
        )

        check(
            ticket["priority"] in valid_priorities,
            f"Ticket {ticket_id}: Invalid priority",
        )

        check(
            ticket["requested_priority"] in valid_priorities,
            f"Ticket {ticket_id}: Invalid requested priority",
        )

        check(
            ticket["status"] in valid_statuses,
            f"Ticket {ticket_id}: Invalid status",
        )

        if ticket["assigned_to"]:

            agent_id = ticket["assigned_to"]

            check(
                agent_id in agent_ids,
                f"Ticket {ticket_id}: Invalid agent",
            )

            agent = users_by_id[agent_id]

            check(
                agent["department_id"]
                == ticket["department_id"],
                f"Ticket {ticket_id}: Agent department mismatch",
            )

            check(
                agent["is_active"] == "True",
                f"Ticket {ticket_id}: Inactive agent",
            )

            check(
                agent_id != ticket["requester_id"],
                f"Ticket {ticket_id}: Self-assignment",
            )

        if ticket["status"] != "open":
            check(
                bool(ticket["assigned_to"]),
                f"Ticket {ticket_id}: Missing assigned agent",
            )

        created_at = datetime.fromisoformat(
            ticket["created_at"]
        )

        updated_at = datetime.fromisoformat(
            ticket["updated_at"]
        )

        requester_created_at = datetime.fromisoformat(
            requester["created_at"]
        )

        check(
            requester_created_at <= created_at <= updated_at,
            f"Ticket {ticket_id}: Invalid timestamps",
        )

    print("PASS: Ticket relationships and business rules")


def validate_comments(comments, tickets, users):
    tickets_by_id = {
        row["id"]: row for row in tickets
    }

    user_ids = {
        row["id"] for row in users
    }

    for comment in comments:

        check(
            comment["ticket_id"] in tickets_by_id,
            "Comment references invalid ticket",
        )

        check(
            comment["user_id"] in user_ids,
            "Comment references invalid user",
        )

        ticket = tickets_by_id[
            comment["ticket_id"]
        ]

        allowed_authors = {
            ticket["requester_id"],
            ticket["assigned_to"],
        }

        check(
            comment["user_id"] in allowed_authors,
            "Invalid comment author",
        )

        if comment["is_internal"] == "True":
            check(
                comment["user_id"] == ticket["assigned_to"],
                "Unauthorized internal comment",
            )

        comment_time = datetime.fromisoformat(
            comment["created_at"]
        )

        created_at = datetime.fromisoformat(
            ticket["created_at"]
        )

        updated_at = datetime.fromisoformat(
            ticket["updated_at"]
        )

        check(
            created_at <= comment_time <= updated_at,
            "Invalid comment timestamp",
        )

    print("PASS: Ticket comments")


def validate_status_events(events, tickets, users):
    tickets_by_id = {
        row["id"]: row for row in tickets
    }

    user_ids = {
        row["id"] for row in users
    }

    events_by_ticket = defaultdict(list)

    for event in events:

        check(
            event["ticket_id"] in tickets_by_id,
            "Event references invalid ticket",
        )

        check(
            event["changed_by"] in user_ids,
            "Event references invalid user",
        )

        events_by_ticket[
            event["ticket_id"]
        ].append(event)

    for ticket in tickets:

        history = sorted(
            events_by_ticket[ticket["id"]],
            key=lambda event: (
                datetime.fromisoformat(
                    event["changed_at"]
                ),
                int(event["id"]),
            ),
        )

        check(
            bool(history),
            f"Ticket {ticket['id']}: Missing status history",
        )

        check(
            history[0]["old_status"] == "",
            "Invalid initial old status",
        )

        check(
            history[0]["new_status"] == "open",
            "Invalid initial status",
        )

        check(
            history[0]["changed_at"] == ticket["created_at"],
            "Initial event timestamp mismatch",
        )

        check(
            history[-1]["new_status"] == ticket["status"],
            "Final status mismatch",
        )

        check(
            history[-1]["changed_at"] == ticket["updated_at"],
            "Final event timestamp mismatch",
        )

        for previous, current in zip(
            history, history[1:]
        ):
            check(
                previous["new_status"]
                == current["old_status"],
                "Broken status transition history",
            )

    print("PASS: Ticket status events")


def main():

    departments = read_csv("departments.csv")
    roles = read_csv("roles.csv")
    users = read_csv("users.csv")
    user_roles = read_csv("user_roles.csv")
    categories = read_csv("categories.csv")
    tickets = read_csv("tickets.csv")
    comments = read_csv("ticket_comments.csv")
    events = read_csv("ticket_status_events.csv")

    datasets = {
        "Departments": departments,
        "Roles": roles,
        "Users": users,
        "Categories": categories,
        "Tickets": tickets,
        "Comments": comments,
        "Status events": events,
    }

    for name, records in datasets.items():
        validate_primary_keys(records, name)

    validate_references(
        departments,
        roles,
        users,
        user_roles,
        categories,
    )

    validate_tickets(
        tickets,
        users,
        categories,
        roles,
        user_roles,
    )

    validate_comments(
        comments,
        tickets,
        users,
    )

    validate_status_events(
        events,
        tickets,
        users,
    )

    print("\nTicket status distribution:")

    print(Counter(
        ticket["status"]
        for ticket in tickets
    ))

    print("\nTicket priority distribution:")

    print(Counter(
        ticket["priority"]
        for ticket in tickets
    ))

    print("\nAll configured validation checks passed.")


if __name__ == "__main__":
    main()
