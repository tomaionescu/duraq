from hypothesis import Phase, settings

# The zoo needs only to see a test fail, so its runs skip shrinking the failing example (tests/zoo.py).
settings.register_profile("zoo", phases=[Phase.explicit, Phase.reuse, Phase.generate])


def pytest_addoption(parser):
    parser.addoption("--seed", type=int, default=None, help="run the simulation with this seed only")
