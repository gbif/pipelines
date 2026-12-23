set -e
cd "$(dirname "$0")"
mvn -f ../../../pom.xml package -pl gbif/ingestion/spark-connect -am -DskipTests
rclone --progress copy target/spark-connect-4.0.62-SNAPSHOT-shaded.jar test:/tmp
kubectl --context test -n test delete --ignore-not-found -f manifest.yaml
kubectl --context test -n test apply -f manifest.yaml
