library(tarshare)

# No declared providers is an ordinary empty snapshot, not a NULL sort input.
expect_identical(tarshare:::tarshare_package_records(character()), list())
expect_identical(tarshare_context()$packages, list())
