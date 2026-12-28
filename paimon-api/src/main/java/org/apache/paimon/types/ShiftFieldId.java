/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.types;

import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.utils.Preconditions;

import java.util.ArrayList;
import java.util.List;

/** Shift non-system field IDs in a {@link DataType} by a fixed offset. */
public class ShiftFieldId extends DataTypeDefaultVisitor<DataType> {

    private final int offset;

    private ShiftFieldId(int offset) {
        this.offset = offset;
    }

    public static RowType shift(RowType rowType, int offset) {
        if (offset == 0) {
            return rowType;
        }
        return (RowType) rowType.accept(new ShiftFieldId(offset));
    }

    public static DataType shift(DataType input, int offset) {
        if (offset == 0) {
            return input;
        }
        return input.accept(new ShiftFieldId(offset));
    }

    @Override
    public DataType visit(ArrayType arrayType) {
        return new ArrayType(arrayType.isNullable(), arrayType.getElementType().accept(this));
    }

    @Override
    public DataType visit(VectorType vectorType) {
        return new VectorType(
                vectorType.isNullable(),
                vectorType.getLength(),
                vectorType.getElementType().accept(this));
    }

    @Override
    public DataType visit(MultisetType multisetType) {
        return new MultisetType(
                multisetType.isNullable(), multisetType.getElementType().accept(this));
    }

    @Override
    public DataType visit(MapType mapType) {
        return new MapType(
                mapType.isNullable(),
                mapType.getKeyType().accept(this),
                mapType.getValueType().accept(this));
    }

    @Override
    public DataType visit(RowType rowType) {
        List<DataField> fields = rowType.getFields();
        List<DataField> shifted = new ArrayList<>(fields.size());
        for (DataField field : fields) {
            DataType shiftedType = field.type().accept(this);
            if (SpecialFields.isSystemField(field.id())) {
                shifted.add(field.newType(shiftedType));
            } else {
                int newId = Math.addExact(field.id(), offset);
                Preconditions.checkArgument(
                        !SpecialFields.isSystemField(newId),
                        "Shifted field id %s overflows into system field id range.",
                        newId);
                shifted.add(field.newId(newId).newType(shiftedType));
            }
        }
        return new RowType(rowType.isNullable(), shifted);
    }

    @Override
    protected DataType defaultMethod(DataType dataType) {
        return dataType;
    }
}
