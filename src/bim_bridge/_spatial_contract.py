"""Request construction and completeness checks for spatial batches."""
import itertools

from .errors import BimBridgeError
from .types import element_payload, guid, utc


OPERATION = 'get-element-spatial-data'


def _options(options):
    options = dict(options)
    options.setdefault('can_retry', False)
    options.setdefault('max_attempts', 1)
    return options


def _payload(model_key, elements, descendants=False, meshes=False, version=None):
    if not isinstance(descendants, bool) or not isinstance(meshes, bool):
        raise TypeError('include_descendants и include_meshes должны быть bool')
    raw = list(itertools.islice(iter(elements), 101))
    if not 1 <= len(raw) <= 100:
        raise ValueError('Нужны от 1 до 100 исходных элементов. Для больших наборов используйте iter_spatial_data.')
    versions = {utc(e['ModelVersionUtc']) for e in raw if isinstance(e, dict) and e.get('ModelVersionUtc')}
    if version:
        versions.add(utc(version))
    if len(versions) > 1:
        raise BimBridgeError('MODEL_CHANGED', 'Входные элементы относятся к разным снимкам', retryable=True)
    keys, seen = [], set()
    for element in raw:
        key = element_payload(element)
        pair = (key['ModelPartId'], key['ElementId'])
        if pair not in seen:
            keys.append(key)
            seen.add(pair)
    result = {'TargetModelKey': guid(model_key), 'ElementIds': keys,
              'IncludeDescendants': descendants, 'IncludeMeshes': meshes}
    if versions:
        result['ModelVersionUtc'] = next(iter(versions))
    return result


def _batch_size(size, meshes):
    size = (5 if meshes else 20) if size is None else size
    if type(size) is not int or not 1 <= size <= 100:
        raise ValueError('batch_size должен быть целым числом от 1 до 100')
    return size


def _inputs(model_key, elements, size, descendants, meshes, snapshot):
    iterator = iter(elements)
    while raw := list(itertools.islice(iterator, size)):
        payload = _payload(model_key, raw, descendants, meshes, snapshot.version)
        if payload.get('ModelVersionUtc'):
            snapshot.accept({'ModelVersionUtc': payload['ModelVersionUtc']})
        yield payload


def _pair(element):
    return guid(element['ModelPartId']), guid(element['ElementId'])


def _complete(result, requested):
    """Predicate for spatial cache admission; never counts no-geometry as failure."""
    try:
        if not isinstance(result, dict) or not result.get('ModelVersionUtc'):
            return False
        utc(result['ModelVersionUtc'])
        if any(result.get(k) for k in ('FailedElementIds', 'ElementErrors', 'Warnings', 'Truncated')):
            return False
        elements = result['Elements']
        expected = {_pair(e) for e in requested}
        actual = [_pair(e['Element']) for e in elements]
        return (len(actual) == len(set(actual)) and set(actual) == expected
                and all(e.get('State') in ('complete', 'no-geometry') for e in elements))
    except (KeyError, TypeError, ValueError, AttributeError):
        return False
