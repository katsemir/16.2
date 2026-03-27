from backend.main import haversine_km, nearest_neighbor_route, predict_fill_levels, HISTORY, CONTAINERS, ContainerRecord


def test_haversine_zero_distance():
    assert haversine_km(50.45, 30.52, 50.45, 30.52) == 0


def test_predict_fill_levels_non_negative():
    HISTORY['bin_test'].clear()
    HISTORY['bin_test'].append({'timestamp': 't1', 'fill_level': 10, 'lat': 0, 'lng': 0})
    HISTORY['bin_test'].append({'timestamp': 't2', 'fill_level': 18, 'lat': 0, 'lng': 0})
    p24, p48, pweek = predict_fill_levels('bin_test', 18)
    assert p24 >= 18
    assert p48 >= p24
    assert pweek >= p48


def test_route_order_contains_all_stops():
    a = ContainerRecord(id='a', fill_level=80, lat=50.45, lng=30.52)
    b = ContainerRecord(id='b', fill_level=92, lat=50.46, lng=30.53)
    route = nearest_neighbor_route([a, b])
    ids = [stop['id'] for stop in route['ordered_stops']]
    assert set(ids) == {'a', 'b'}
    assert route['estimated_distance_km'] > 0
