XXX The devpi-server REST HTTP API
==================================

We demonstrate the devpi-server ReST API using curl interactively.
You can issue the same commands with a ``devpi-server`` process
running with defaults.


Creating a user, index, project and release file
--------------------------------------------------

Creating a user::

    $ curl -H "Accept: application/json" -H "Content-Type: application/json" \
           -d '{"password": "123", "email": "alice@example.com"}' -s \
           -X PUT http://localhost:3141/alice
    {
      "status": 201, 
      "type": "userconfig", 
      "result": {
        "username": "alice", 
        "email": "alice@example.com"
      }
    }

Create an ``alice/dev`` index inheriting directly from ``root/pypi``,
using the just created "alice" credentials::

    $ curl -H "Accept: application/json" -H "Content-Type: application/json" \
           --user alice:123 -s -d '{"bases": ["root/pypi"]}' \
           -X PUT http://localhost:3141/alice/dev
    {
      "status": 201, 
      "type": "indexconfig", 
      "result": {
        "type": "stage", 
        "bases": [
          "root/pypi"
        ], 
        "volatile": true
      }
    }

Registering an ``example`` project in the new ``alice/dev`` index::

     $ curl -H "Accept: application/json" -H "Content-Type: application/json"  \
           --user alice:123 -s  \
           -X PUT http://localhost:3141/alice/dev/example
     {
       "status": 201, 
       "message": "project 'example' created"
     }

Looking at list of projects in ``alice/dev`` index::

     $ curl -H "Accept: application/json" -s \
           -X GET http://localhost:3141/alice/dev/
     {
       "status": 200, 
       "type": "list:projectconfig", 
       "result": [
         "example"
       ]
     }

Registering release files and docs (Unimplemented)
-----------------------------------------------------------------

Uploading an release file for the ``example`` project::

     curl -H "Accept: application/json" 
           --user alice:123 -s  \
           --data-binary @example-1.0.tar.gz
           -X PUT http://localhost:3141/alice/dev/example/1.0/example-1.0.tar.gz

Uploading documentation for a particular version::

     curl -H "Accept: application/json"
           --user alice:123 -s  \
           --data-binary @doc.zip -X PUT \
           http://localhost:3141/alice/dev/example/1.0/example-1.0-doc.zip

Atomic batch upload of all wheels of one version
------------------------------------------------

When a CI build produces several platform wheels, uploading them one by one
exposes a partial release on the simple index until the last file has been
received.  The batch endpoint instead accepts a single ZIP archive containing
the complete, immutable set of wheels for one project version and makes all
of them visible in one transaction.

The request body is a ZIP file whose top-level entries are the raw wheel
files.  Both stored and deflate compressed entries are accepted.  Every wheel
must have a PEP 427 filename and core ``METADATA`` (``Name``/``Version``)
matching the project and version in the URL.  The batch must contain at least
one wheel and no duplicate filenames::

    $ zip release.zip example-1.0-py3-none-any.whl \
                      example-1.0-cp311-cp311-manylinux_2_17_x86_64.whl
    $ curl -H "Accept: application/json" \
           -H "Content-Type: application/zip" \
           --user alice:123 -s \
           --data-binary @release.zip \
           -X POST http://localhost:3141/alice/dev/+batch/example/1.0
    {
      "status": 201,
      "type": "wheelbatch",
      "message": "batch release stored",
      "result": {
        "project": "example",
        "version": "1.0",
        "created": true,
        "files": [
          "example-1.0-py3-none-any.whl",
          "example-1.0-cp311-cp311-manylinux_2_17_x86_64.whl"
        ]
      }
    }

Only local private (non-mirror) indexes accept batch uploads, using the same
upload permissions as ordinary releases.  The request body is streamed to
disk, so large batches only keep small chunks in memory.

If the version has no release files yet, none of the wheels are listed on the
simple index before the request succeeds; afterwards all of them are listed
at once.  If the version already has release files, the request is treated as
a resend of the same release only when the stored filenames and byte digests
match the batch exactly.  Such an identical resend returns ``200`` with
``"created": false`` and does not add files or create a new commit.  Any
difference in the file set or in a file's digest is rejected with ``409`` and
the stored version is left untouched.

Errors are reported with distinct ``4xx`` codes:

* ``400`` malformed request, empty batch, non-wheel or duplicate entries
* ``401``/``403`` missing or insufficient upload permissions
* ``404`` unknown index or a mirror index
* ``409`` conflicting content for an already existing version
* ``415`` the body is not a valid ZIP archive or uses an unsupported
  compression method
* ``422`` a wheel is corrupted or truncated, fails a CRC/integrity check, has
  an invalid filename, or its core metadata does not identify the requested
  project and version

On any error the version metadata and the simple index remain exactly as they
were before the attempt, even when the failing member is the last file inside
one of the wheels.

Listing all files for ``example`` project, indexed by version::

      curl -H "Accept: application/json" -s \
           -X GET http://localhost:3141/alice/dev/example

Deleting files belonging to a particular version::

      curl -H "Accept: application/json" -s \
           -X DELETE http://localhost:3141/alice/dev/example/1.0

Deleting a project::

      curl -H "Accept: application/json" -s \
           -X DELETE http://localhost:3141/alice/dev/example/

Getting index or user information
--------------------------------------------------

Getting index configuration::

    $ curl --user alice:123 -s -X GET http://localhost:3141/alice/dev
    {
      "status": 200, 
      "type": "indexconfig", 
      "result": {
        "volatile": true, 
        "bases": [
          "root/pypi"
        ], 
        "type": "stage"
      }
    }

Getting user information::

    $ curl --user alice:123 -s -X GET http://localhost:3141/alice
    {
      "status": 200, 
      "type": "userconfig", 
      "result": {
        "username": "alice", 
        "email": "alice@example.com", 
        "indexes": {
          "dev": {
            "volatile": true, 
            "bases": [
              "root/pypi"
            ], 
            "type": "stage"
          }
        }
      }
    }

Getting all users and indexes::

    $ curl --user alice:123 -s -X GET http://localhost:3141/
    {
      "status": 200, 
      "type": "list:userconfig", 
      "result": {
        "hpk": {
          "username": "hpk", 
          "email": "qwe", 
          "indexes": {
            "dev": {
              "type": "stage", 
              "bases": [
                "root/dev"
              ], 
              "volatile": true
            }
          }
        }, 
        "root": {
          "username": "root", 
          "indexes": {
            "pypi": {
              "volatile": false, 
              "bases": [], 
              "type": "mirror"
            }, 
            "dev": {
              "type": "stage", 
              "bases": [
                "root/pypi"
              ], 
              "volatile": true
            }
          }
        }, 
        "alice": {
          "username": "alice", 
          "email": "alice@example.com", 
          "indexes": {
            "dev": {
              "volatile": true, 
              "bases": [
                "root/pypi"
              ], 
              "type": "stage"
            }
          }
        }
      }
    }

Deleting an index or user
--------------------------------------------------

Deleting an index::

    $ curl --user alice:123 -s -X DELETE http://localhost:3141/alice/dev
    {
      "status": 201, 
      "message": "index alice/dev deleted"
    }

Deleting a user::

    $ curl --user alice:123 -s -X DELETE http://localhost:3141/alice
    {
      "status": 200, 
      "message": "user 'alice' deleted"
    }
