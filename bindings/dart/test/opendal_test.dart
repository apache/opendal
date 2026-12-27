import 'dart:io' as io;
import 'dart:typed_data';

import 'package:flutter_rust_bridge/flutter_rust_bridge.dart'
    show AnyhowException;
import 'package:opendal/opendal.dart';
import 'package:test/test.dart';

void main() {
  group('opendal unit test', () {
    test('Storage.fromUri lets map override query options', () async {
      final temp = await io.Directory.systemTemp.createTemp('opendal-uri-');
      addTearDown(() => temp.delete(recursive: true));
      final query = await temp.createTemp('query-');
      await io.File('${query.path}/file').writeAsBytes([1]);
      await io.File('${temp.path}/file').writeAsBytes([2]);
      final uri = 'fs:///?root=${Uri.encodeComponent(query.path)}';

      final fromQuery = await Storage.fromUri(uri);
      expect(await fromQuery.initFile()('file').read(), [1]);

      final overridden = await Storage.fromUri(uri, map: {'ROOT': temp.path});
      expect(await overridden.initFile()('file').read(), [2]);
    });

    test('Storage.fromUri reports malformed URIs as ConfigInvalid', () async {
      await expectLater(
        Storage.fromUri('memory://['),
        throwsA(
          isA<AnyhowException>().having(
            (e) => e.message,
            'message',
            contains('ConfigInvalid'),
          ),
        ),
      );
    });

    group('opendal fs schema', () {
      test('File and Directory functions in fs schema', () async {
        final tempDir = io.Directory.systemTemp.createTempSync('opendal-fs-');
        addTearDown(() => tempDir.deleteSync(recursive: true));

        final storage = await Storage.init(
          schemeStr: 'fs',
          map: {'root': tempDir.path},
        );
        final File = storage.initFile();
        var testFile = File("test_1.txt");
        expect(await testFile.exists(), false);

        var anotherFile = File("test.txt");
        expect(await anotherFile.exists(), false);

        final Directory = storage.initDir();

        var testDir = Directory("test_dir/");
        await testDir.create();
        expect(await testDir.exists(), true);
      });
    });

    test('Unknown scheme reports an unsupported service', () async {
      await expectLater(
        Storage.init(schemeStr: 'unknown', map: {}),
        throwsA(
          isA<AnyhowException>().having(
            (e) => e.message,
            'message',
            contains('Unsupported'),
          ),
        ),
      );
    });

    group('opendal memory schema', () {
      test(
        'Missing stat reports NotFound and leaves the file usable',
        () async {
          final storage = await Storage.init(schemeStr: 'memory', map: {});
          final File file = storage.initFile()('missing.txt');
          final notFound = throwsA(
            isA<AnyhowException>().having(
              (e) => e.message,
              'message',
              contains('NotFound'),
            ),
          );

          await expectLater(file.stat(), notFound);
          expect(file.statSync, notFound);

          final data = Uint8List.fromList([1, 2, 3]);
          file.writeSync(data);
          expect(await file.read(), data);
        },
      );

      test('File and Directory functions in memory schema', () async {
        final storage = await Storage.init(
          schemeStr: "memory",
          map: {"root": "/tmp"},
        );
        final Directory = storage.initDir();

        var testDir = Directory("test/");
        await testDir.create();
        expect(
          await testDir.exists(),
          isTrue,
        ); // Directory exists after creation

        final meta = await testDir.stat();
        expect(meta, isNotNull);
        expect(meta.isFile, false);
        expect(meta.isDirectory, true);
      });

      test('File read/write round-trip', () async {
        final storage = await Storage.init(
          schemeStr: "memory",
          map: {"root": "/tmp"},
        );
        final File = storage.initFile();
        var testFile = File("roundtrip.txt");
        final data = Uint8List.fromList([1, 2, 3, 4, 5]);

        await testFile.write(data);
        expect(await testFile.exists(), true);

        final readData = await testFile.read();
        expect(readData, equals(data));
      });

      test('File read from missing path throws', () async {
        final storage = await Storage.init(
          schemeStr: "memory",
          map: {"root": "/tmp"},
        );
        final File = storage.initFile();
        var missingFile = File("nonexistent.txt");

        expect(() async => await missingFile.read(), throwsA(anything));
      });

      test('File overwrite semantics', () async {
        final storage = await Storage.init(
          schemeStr: "memory",
          map: {"root": "/tmp"},
        );
        final File = storage.initFile();
        var testFile = File("overwrite.txt");

        await testFile.write(Uint8List.fromList([1, 2, 3]));
        await testFile.write(Uint8List.fromList([4, 5]));

        final readData = await testFile.read();
        expect(readData, equals(Uint8List.fromList([4, 5])));
      });
    });
  });
}
