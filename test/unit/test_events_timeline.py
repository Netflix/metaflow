from metaflow.cards import EventsTimeline, Markdown


def test_update_copies_event_data_so_reusing_the_dict_preserves_events():
    timeline = EventsTimeline(title="Agent actions")
    event_data = {"action": "tool_call"}

    for call in range(3):
        event_data["call"] = call
        timeline.update(event_data)

    assert event_data == {"action": "tool_call", "call": 2}

    events = timeline.render()["events"]
    assert sorted(event["metadata"]["call"] for event in events) == [0, 1, 2]
    assert all("timestamp" in event["metadata"] for event in events)
    assert len({id(event["metadata"]) for event in events}) == 3


def test_update_copies_payloads_so_reusing_the_dict_preserves_events():
    timeline = EventsTimeline(title="Agent actions")
    payloads = {"notes": Markdown("first")}

    timeline.update({"call": 0}, payloads=payloads)
    payloads["notes"] = Markdown("second")
    timeline.update({"call": 1}, payloads=payloads)
    payloads["extra"] = Markdown("extra")

    events = timeline.render()["events"]
    assert len(events) == 2
    assert all(set(event["payloads"]) == {"notes"} for event in events)
    assert sorted(event["payloads"]["notes"]["source"].strip() for event in events) == [
        "first",
        "second",
    ]
