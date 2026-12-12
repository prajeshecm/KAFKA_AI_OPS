def mentions_required(outputs: dict, reference_outputs: dict) -> dict:
    """Pass if the diagnosis mentions every required phrase from the reference answer."""
    diagnosis = outputs.get("diagnosis", "").lower()
    required = reference_outputs.get("must_mention", [])
    print(f"[eval] checking {len(required)} required phrase(s)")

    missing = [phrase for phrase in required if phrase.lower() not in diagnosis]
    for phrase in required:
        print(f"[eval]   '{phrase}': {'found' if phrase not in missing else 'MISSING'}")

    passed = not missing
    print(f"[eval] result = {'PASS' if passed else 'FAIL'}")
    return {"key": "mentions_required", "score": 1 if passed else 0,
            "comment": f"missing: {missing}" if missing else "all found"}


if __name__ == "__main__":
    # Test the evaluator by hand with a fake diagnosis, no model or LangSmith needed
    reference = {"verdict": "backlog", "must_mention": ["EMPTY"]}
    good = {"diagnosis": "The group is EMPTY with 0 members, so a backlog built up."}
    bad = {"diagnosis": "Lag looks high, maybe a slow consumer."}

    print("--- good diagnosis ---")
    print(mentions_required(good, reference))
    print("--- bad diagnosis ---")
    print(mentions_required(bad, reference))
