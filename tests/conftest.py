def pytest_addoption(parser):
    parser.addoption("--seed", type=int, default=None, help="run the simulation with this seed only")
