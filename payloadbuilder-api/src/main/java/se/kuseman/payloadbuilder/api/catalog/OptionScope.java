package se.kuseman.payloadbuilder.api.catalog;

/** Where an option (WITH) is accepted. See {@link OptionInfo}. */
public enum OptionScope
{
    /** A table source or a table valued function: {@code FROM tbl WITH (...)}, {@code FROM func() WITH (...)} */
    READ,
    /** The target of an insert: {@code INSERT INTO tbl WITH (...)} */
    INSERT,
    /** The target of a select into: {@code SELECT ... INTO tbl WITH (...)} */
    SELECT_INTO
}
