import pytest

model_io = pytest.importorskip('baskervillehall.model_io')


class _S3:
    def __init__(self, keys):
        self.keys = set(keys)

    def list_objects_v2(self, Bucket, Prefix):
        return {'Contents': [{'Key': k} for k in sorted(self.keys) if k.startswith(Prefix)]}

    def delete_object(self, Bucket, Key):
        self.keys.discard(Key)


@pytest.mark.parametrize('keep_prefix', ['', 's3://'])
def test_cleanup_keeps_the_model_just_saved(keep_prefix):
    folder = 'anton/baslervillehall/models_no_static_classifier/global/generic'
    s3 = _S3({'baslervillehall/models_no_static_classifier/global/generic/2026_12_08___11_49.pkl',
              'baslervillehall/models_no_static_classifier/global/generic/2026_12_08___15_49.pkl',
              'baslervillehall/models_no_static_classifier/global/generic/index.txt'})
    m = object.__new__(model_io.ModelIO)
    m.logger = __import__('logging').getLogger('test')
    m._create_session = lambda: s3
    m._delete_old_models(folder, keep=keep_prefix + folder + '/2026_12_08___15_49.pkl')
    assert s3.keys == {'baslervillehall/models_no_static_classifier/global/generic/2026_12_08___15_49.pkl',
                       'baslervillehall/models_no_static_classifier/global/generic/index.txt'}
