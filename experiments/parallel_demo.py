import time
from concurrent.futures import ProcessPoolExecutor


def process_ticket(ticket_id):
    time.sleep(2)
    return f"Ticket {ticket_id} processed"


if __name__ == "__main__":
    tickets = [101, 102, 103, 104]

    # Sequential execution
    start = time.perf_counter()

    for ticket in tickets:
        print(process_ticket(ticket))

    print("Sequential time:", time.perf_counter() - start)

    print("-------------------------")

    # Multiple process execution
    start = time.perf_counter()

    with ProcessPoolExecutor(max_workers=4) as executor:
        results = executor.map(process_ticket, tickets)

        for result in results:
            print(result)

    print("Parallel time:", time.perf_counter() - start)