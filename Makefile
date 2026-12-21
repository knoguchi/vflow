VERSION= 1.0.0
PACKAGES= $(shell find . -name '*.go' -print0 | xargs -0 -n1 dirname | sort --unique)
LDFLAGS= -ldflags "-X main.version=${VERSION}"
DEBPATH= scripts/dpkg
RPMPATH= scripts/rpmbuild
ARCH=`uname -m`
DEB_ARCH=$(shell dpkg --print-architecture)

default: test

test:
	go test -v ./... -timeout 1m

bench:
	go test -v ./... -bench=. -timeout 2m

run: build
	cd vflow; ./vflow -sflow-workers 100 -ipfix-workers 100

debug: build
	cd vflow; ./vflow -sflow-workers 100 -ipfix-workers 100 -verbose=true

gctrace: build
	cd vflow; env GODEBUG=gctrace=1 ./vflow -sflow-workers 100 -ipfix-workers 100

lint:
	go vet ./...

cyclo:
	gocyclo -over 15 $(PACKAGES)

errcheck:
	errcheck ./...

tools:
	go get github.com/kisielk/errcheck
	go get github.com/alecthomas/gocyclo

build: 
	cd vflow; CGO_ENABLED=0 go build $(LDFLAGS)
	cd stress; CGO_ENABLED=0 go build

# Kafka consumer examples; built into bin/ and not part of the Debian package.
.PHONY: consumers
consumers:
	mkdir -p bin
	CGO_ENABLED=0 go build -o bin/vflow-consumer-cli ./consumers/cli
	CGO_ENABLED=0 go build -o bin/vflow-consumer-clickhouse ./consumers/clickhouse

dpkg: build
	rm -rf ${DEBPATH}/etc ${DEBPATH}/lib ${DEBPATH}/usr ${DEBPATH}/var
	mkdir -p ${DEBPATH}/usr/bin ${DEBPATH}/usr/lib/systemd/system
	mkdir -p ${DEBPATH}/usr/share/doc/vflow ${DEBPATH}/usr/share/lintian/overrides ${DEBPATH}/usr/share/man/man1
	mkdir -p ${DEBPATH}/etc/vflow ${DEBPATH}/etc/logrotate.d ${DEBPATH}/var/lib/vflow
	cp vflow/vflow ${DEBPATH}/usr/bin/
	cp stress/stress ${DEBPATH}/usr/bin/vflow_stress
	strip --strip-unneeded ${DEBPATH}/usr/bin/vflow ${DEBPATH}/usr/bin/vflow_stress
	cp scripts/vflow.service ${DEBPATH}/usr/lib/systemd/system/vflow.service
	cp scripts/vflow.logrotate ${DEBPATH}/etc/logrotate.d/vflow
	cp scripts/vflow.conf ${DEBPATH}/etc/vflow/vflow.conf
	cp scripts/kafka.conf ${DEBPATH}/etc/vflow/mq.conf
	cp scripts/ipfix.elements ${DEBPATH}/etc/vflow/
	gzip -9n -c scripts/vflow.1 > ${DEBPATH}/usr/share/man/man1/vflow.1.gz
	gzip -9n -c scripts/vflow_stress.1 > ${DEBPATH}/usr/share/man/man1/vflow_stress.1.gz
	cp scripts/copyright ${DEBPATH}/usr/share/doc/vflow/copyright
	gzip -9n -c scripts/changelog > ${DEBPATH}/usr/share/doc/vflow/changelog.gz
	cp scripts/vflow.lintian ${DEBPATH}/usr/share/lintian/overrides/vflow
	cp LICENSE ${DEBPATH}/usr/share/doc/vflow/
	find ${DEBPATH} -path ${DEBPATH}/DEBIAN -prune -o -type d -exec chmod 0755 {} +
	find ${DEBPATH} -path ${DEBPATH}/DEBIAN -prune -o -type f -exec chmod 0644 {} +
	chmod 0755 ${DEBPATH}/usr/bin/vflow ${DEBPATH}/usr/bin/vflow_stress
	chmod 0755 ${DEBPATH}/DEBIAN/postinst ${DEBPATH}/DEBIAN/prerm ${DEBPATH}/DEBIAN/postrm
	sed -i 's/%VERSION%/${VERSION}/; s/%ARCH%/${DEB_ARCH}/' ${DEBPATH}/DEBIAN/control
	dpkg-deb --root-owner-group -b ${DEBPATH} scripts/vflow-${VERSION}-${DEB_ARCH}.deb
	sed -i 's/${VERSION}/%VERSION%/; s/${DEB_ARCH}/%ARCH%/' ${DEBPATH}/DEBIAN/control

rpm: build
	sed -i 's/%VERSION%/${VERSION}/' ${RPMPATH}/SPECS/vflow.spec
	rm -rf ${RPMPATH}/SOURCES/
	mkdir ${RPMPATH}/SOURCES/
	cp vflow/vflow ${RPMPATH}/SOURCES/
	cp stress/stress ${RPMPATH}/SOURCES/vflow_stress
	cp scripts/vflow.conf ${RPMPATH}/SOURCES/
	cp scripts/vflow.init ${RPMPATH}/SOURCES/vflow.service
	cp scripts/vflow.logrotate ${RPMPATH}/SOURCES/
	cp scripts/kafka.conf ${RPMPATH}/SOURCES/mq.conf
	cp scripts/ipfix.elements ${RPMPATH}/SOURCES/
	cp LICENSE ${RPMPATH}/SOURCES/license
	cp NOTICE ${RPMPATH}/SOURCES/notice
	apt-get install rpm
	rpmbuild -ba ${RPMPATH}/SPECS/vflow.spec --define "_topdir `pwd`/scripts/rpmbuild"
	sed -i 's/${VERSION}/%VERSION%/' ${RPMPATH}/SPECS/vflow.spec
