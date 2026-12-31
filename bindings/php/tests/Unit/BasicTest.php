<?php
/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

it('opendal-php extension loaded', function () {
    expect(extension_loaded('opendal-php'))->toBeTrue();
});

it('class & methods exists', function ($class, $methods) {
    expect(class_exists($class))->toBeTrue();
    foreach ($methods as $method) {
        expect(method_exists($class, $method))->toBeTrue();
    }
})->with([
    ['OpenDAL\Operator', ['is_exist', 'read', 'write', 'delete', 'stat', 'create_dir', 'write_binary']],
    ['OpenDAL\Metadata', []],
    ['OpenDAL\EntryMode', []],
]);

describe('Operator::from_uri', function () {
    it('opens a URI without extra options', function () {
        $op = \OpenDAL\Operator::from_uri('memory:///');
        $op->write('hello.txt', 'hello');
        expect($op->read('hello.txt'))->toBe('hello');
    });

    it('overrides a query option with an explicit empty value', function () {
        $uri = 'memory:///?layers=unknown';
        expect(fn () => \OpenDAL\Operator::from_uri($uri, []))
            ->toThrow(\OpenDAL\Exception::class, 'Unsupported');

        $op = \OpenDAL\Operator::from_uri($uri, ['LAYERS' => '']);
        expect($op->is_exist('missing'))->toBe(0);
    });

    it('rejects a malformed URI', function () {
        \OpenDAL\Operator::from_uri('s3://[');
    })->throws(\OpenDAL\Exception::class, 'ConfigInvalid');
});

describe('throw exception', function () {
    it('invalid driver', function () {
        new \OpenDAL\Operator('invalid', []);
    })->throws(\OpenDAL\Exception::class, 'scheme is not registered');

    it('unspecified root path', function () {
        new \OpenDAL\Operator('fs', []);
    })->throws(\OpenDAL\Exception::class, 'root is not specified');

    it('read non-exist file', function () {
        $op = new \OpenDAL\Operator('fs', ['root' => '/tmp']);
        $op->read('non-exist.txt');
    })->throws('Exception');

    it('reports a missing memory object as a PHP exception', function (string $path, string $pathInMessage) {
        $op = new \OpenDAL\Operator('memory', []);

        try {
            $op->read($path);
        } catch (\Exception $e) {
            expect($e)->toBeInstanceOf(\OpenDAL\Exception::class)
                ->and($e->getMessage())->toStartWith('NotFound ')
                ->toContain($pathInMessage)
                ->and($e->getTrace()[0]['function'] ?? null)->toBe('read');
            return;
        }

        $this->fail('Expected reading a missing object to throw an exception.');
    })->with([
        ['missing.txt', 'missing.txt'],
        ["missing\0name", 'missing\0name'],
    ]);
});

it('initialization OpenDAL', function () {
    $op = new \OpenDAL\Operator('fs', ['root' => '/tmp']);

    expect($op)
        ->toBeInstanceOf(\OpenDAL\Operator::class)
        ->not->toHaveProperty('op')
        ->not->toThrow(Exception::class);
});

it('rejects a path with invalid UTF-8', function () {
    $op = new \OpenDAL\Operator('memory', []);

    $op->write("invalid path \x80", 'content');
})->throws(TypeError::class)->expectExceptionMessage('Invalid value given for argument `path`.');
